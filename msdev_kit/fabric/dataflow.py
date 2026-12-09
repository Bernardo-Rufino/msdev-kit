import os
import re
import copy
import json
import uuid
import time
import base64
import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
from typing import Callable, Dict, List, Optional
from pydantic import BaseModel, ConfigDict
from msdev_kit.http import RequestPacer, request_with_retry
from .utilities import create_directory
from .workspace import Workspace
from .refresh import AlreadyRunningPolicy, resolve_refresh_conflict
from urllib.parse import quote


class ComputeEngineSettingsModel(BaseModel):
    model_config = ConfigDict(extra='forbid')

    allowFastCopy: Optional[bool] = None
    allowPartitionedCompute: Optional[bool] = None
    allowModernEvaluationEngine: Optional[bool] = None
    enableVorder: Optional[bool] = None
    enableOptimizedCopyToLakehouse: Optional[bool] = None
    maxConcurrency: Optional[int] = None


class Dataflow:

    def __init__(self, token: str):
        """Initialize the Dataflow client.

        Args:
            token: Power BI or Fabric bearer token.
        """
        self.main_url = 'https://api.powerbi.com/v1.0/myorg'
        self.fabric_api_base_url = 'https://api.fabric.microsoft.com'
        self.token = token
        self.headers = {'Authorization': f'Bearer {self.token}'}
        self.workspace = Workspace(self.token)
        self._request_pacer = RequestPacer(requests_per_minute=200)

        # Directories
        self.dataflows_dir = './data/dataflows'
        self.directories = [self.dataflows_dir]

        for dir in self.directories:
            create_directory(dir)


    def _request_with_retry(
        self,
        method: str,
        url: str,
        max_retries: int = 3,
        log_retries: bool = True,
        on_rate_limit: Optional[Callable[[float], None]] = None,
        **kwargs,
    ) -> requests.Response:
        """
        Compatibility wrapper around the shared HTTP retry helper.
        """
        return request_with_retry(
            method,
            url,
            max_retries=max_retries,
            pacer=getattr(self, '_request_pacer', None),
            request_func=requests.request,
            sleep=time.sleep,
            log_retries=log_retries,
            on_rate_limit=on_rate_limit,
            **kwargs,
        )


    def get_refresh_history(self, workspace_id: str, dataflow_id: str) -> List[Dict]:
        """Return Power BI Dataflow Gen1 refresh transactions."""
        if not workspace_id or not dataflow_id:
            raise ValueError('workspace_id and dataflow_id are required')
        url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}/transactions'
        response = self._request_with_retry('GET', url, headers=self.headers, timeout=30)
        if response.status_code != 200:
            raise RuntimeError(f'Refresh history failed: HTTP {response.status_code}')
        return response.json()['value']

    def cancel_refresh(self, workspace_id: str, transaction_id: str) -> Dict:
        """Request cancellation of an identified Power BI Dataflow Gen1 transaction."""
        if not workspace_id or not transaction_id:
            raise ValueError('workspace_id and transaction_id are required')
        encoded_id = quote(transaction_id, safe='')
        url = f'{self.main_url}/groups/{workspace_id}/dataflows/transactions/{encoded_id}/cancel'
        response = self._request_with_retry('POST', url, headers=self.headers, timeout=30)
        if response.status_code != 200:
            raise RuntimeError(f'Cancellation failed: HTTP {response.status_code}')
        result = response.json()
        if str(result.get('status', '')).lower() not in ('successfullymarked', 'alreadyconcluded'):
            raise RuntimeError('Dataflow cancellation was not accepted')
        return result

    def refresh(
        self, workspace_id: str, dataflow_id: str, notify_option: str = 'NoNotification',
        *, on_already_running: AlreadyRunningPolicy = 'fail',
        timeout_seconds: float = 3600, polling_interval_seconds: float = 30,
    ) -> Dict:
        """Submit a Gen1 refresh after applying the selected conflict policy.

        Acceptance is not completion. The REST endpoint does not guarantee a
        transaction ID in its response. Do not treat a request ID as a transaction ID.
        """
        if not workspace_id or not dataflow_id:
            raise ValueError('workspace_id and dataflow_id are required')
        if notify_option not in ('NoNotification', 'MailOnFailure'):
            raise ValueError('Unsupported notify_option')
        reused = resolve_refresh_conflict(
            lambda: self.get_refresh_history(workspace_id, dataflow_id),
            lambda transaction_id: self.cancel_refresh(workspace_id, transaction_id),
            id_key='id', policy=on_already_running,
            timeout_seconds=timeout_seconds,
            polling_interval_seconds=polling_interval_seconds,
        )
        if reused is not None:
            return reused
        url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}/refreshes'
        response = self._request_with_retry(
            'POST', url, headers=self.headers, timeout=30,
            json={'notifyOption': notify_option},
        )
        if response.status_code not in (200, 202):
            raise RuntimeError(f'Refresh request failed: HTTP {response.status_code}')
        return {'message': 'Accepted', 'request_id': response.headers.get('x-ms-request-id', '')}

    def _get_dataflow_pbi_definition(
        self,
        workspace_id: str,
        dataflow_id: str,
        log_retries: bool = True,
        on_rate_limit: Optional[Callable[[float], None]] = None,
        headers: Optional[Dict] = None,
    ) -> Dict:
        """
        Fetches a dataflow definition from the Power BI REST API.
        Works for Gen1 and Gen2 (standard) dataflows.

        Args:
            workspace_id (str): The workspace ID.
            dataflow_id (str): The dataflow ID.

        Returns:
            Dict: A dictionary with 'message' ('Success' or error) and 'content' (full API response).
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}

        if dataflow_id == '':
            return {'message': 'Missing dataflow id, please check.', 'content': ''}

        request_url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}'
        r = self._request_with_retry(
            'GET',
            request_url,
            headers=headers if headers is not None else self.headers,
            log_retries=log_retries,
            on_rate_limit=on_rate_limit,
        )

        if r.status_code == 200:
            return {'message': 'Success', 'content': json.loads(r.content)}
        else:
            try:
                response = json.loads(r.content)
                error_message = response['error']['message']
            except Exception:
                error_message = r.text
            return {'message': {'error': error_message, 'status_code': r.status_code}}


    def get_dataflow_name(self, workspace_id: str, dataflow_id: str) -> str:
        """
        Resolves the display name of a dataflow by its ID.
        Tries the Power BI API first (Gen1 + Gen2 standard), then falls back
        to the Fabric API (Gen2 CI/CD).

        Args:
            workspace_id (str): The workspace ID.
            dataflow_id (str): The dataflow ID.

        Returns:
            str: The dataflow display name, or empty string if not found.
        """
        # Try PBI API first (covers Gen1 and Gen2 non-CI/CD)
        result = self._get_dataflow_pbi_definition(workspace_id, dataflow_id)
        if result.get('message') == 'Success':
            return result['content'].get('name', '')

        # Fall back to Fabric API (Gen2 CI/CD)
        api_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows/{dataflow_id}'
        response = self._request_with_retry('GET', api_url, headers=self.headers)
        if response.status_code == 200:
            return response.json().get('displayName', '')

        return ''


    def list_dataflows(self, workspace_id: str = '', export: bool = True) -> Dict:
        """
        List all dataflows in a workspace, including Gen1, Gen2 (standard), and Gen2 CI/CD (Fabric native).

        Fetches from both the Power BI REST API (Gen1 and Gen2 standard) and the Fabric API
        (Gen2 CI/CD). Results are merged and deduplicated by dataflow ID, with a 'source' column
        indicating the origin ('pbi', 'fabric', or 'both').

        Args:
            workspace_id (str): The workspace ID to list dataflows from.
            export (bool): Save the inventory to Excel. Disable for concurrent
                read-only discovery when another client uses the same path.

        Returns:
            Dict: status message and content (list of dataflow records).
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}

        if export:
            workspace_name = self.workspace.get_workspace_details(workspace_id).get('content', {}).get('name', 'notFound')
            filename = f'dataflows_{workspace_name}.xlsx'

        # Fetch from PBI API (Gen1 + Gen2 standard)
        pbi_url = f'{self.main_url}/groups/{workspace_id}/dataflows'
        pbi_response = self._request_with_retry('GET', pbi_url, headers=self.headers)

        pbi_records = []
        if pbi_response.status_code == 200:
            pbi_data = json.loads(pbi_response.content).get('value', [])
            pbi_df = pd.DataFrame(pbi_data)
            if not pbi_df.empty:
                pbi_df['source'] = 'pbi'
                # Normalize ID column name
                if 'objectId' in pbi_df.columns:
                    pbi_df = pbi_df.rename(columns={'objectId': 'id'})
                pbi_records = pbi_df.to_dict('records')

        # Fetch from Fabric API (Gen2 CI/CD)
        fabric_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows'
        fabric_response = self._request_with_retry('GET', fabric_url, headers=self.headers)

        fabric_records = []
        if fabric_response.status_code == 200:
            fabric_data = []
            while True:
                page = fabric_response.json()
                fabric_data.extend(page.get('value', []))
                continuation_uri = page.get('continuationUri')
                if not continuation_uri:
                    break
                fabric_response = self._request_with_retry(
                    'GET', continuation_uri, headers=self.headers
                )
                if fabric_response.status_code != 200:
                    return {'message': {'error': 'Could not read all Fabric dataflow pages',
                                        'status_code': fabric_response.status_code},
                            'content': ''}
            fabric_df = pd.json_normalize(fabric_data)
            if not fabric_df.empty:
                fabric_df['name'] = fabric_df['displayName']
                fabric_df.drop(columns=['displayName'], inplace=True)
                if 'generation' not in fabric_df.columns:
                    fabric_df['generation'] = 2.1
                else:
                    fabric_df['generation'] = fabric_df['generation'].fillna(2.1)
                fabric_df['source'] = 'fabric'
                fabric_records = fabric_df.to_dict('records')

        # Check if both APIs failed
        if pbi_response.status_code != 200 and fabric_response.status_code != 200:
            try:
                error_message = json.loads(pbi_response.content)['error']['message']
            except Exception:
                error_message = pbi_response.text
            return {'message': {'error': error_message, 'content': ''}}

        # Merge and deduplicate by ID
        pbi_ids = {r['id'] for r in pbi_records if 'id' in r}
        fabric_ids = {r['id'] for r in fabric_records if 'id' in r}
        both_ids = pbi_ids & fabric_ids

        merged = []
        for r in pbi_records:
            if r.get('id') in both_ids:
                r['source'] = 'both'
            merged.append(r)
        for r in fabric_records:
            if r.get('id') not in pbi_ids:
                merged.append(r)

        df = pd.json_normalize(merged)
        if 'name' in df.columns:
            df = df.sort_values(by='name', key=lambda s: s.str.lower()).reset_index(drop=True)
        if export:
            df.to_excel(f'{self.dataflows_dir}/{filename}', index=False)
        result = json.loads(df.to_json(orient='records'))

        return {'message': 'Success', 'content': result}
            

    def get_dataflow_details(self, workspace_id: str = '', dataflow_id: str = '', folder_name: str = '') -> Dict:
        """
        Get all details from a specific dataflow in a workspace and save to a JSON file.

        Args:
            workspace_id (str, optional): workspace id to search for.
            dataflow_id (str, optional): dataflow id to get the details.
            folder_name (str, optional): folder name to save the JSON file. If not provided, uses the workspace name.

        Returns:
            Dict: status message and content.
        """
        result = self._get_dataflow_pbi_definition(workspace_id, dataflow_id)

        if result.get('message') != 'Success':
            return result

        response = result['content']

        if folder_name == '':
            folder_name = self.workspace.get_workspace_details(workspace_id).get('content', {}).get('name', 'notFound')

        # Save to json file
        filepath = f'{self.dataflows_dir}/{folder_name}/dataflows'
        filename = f'{filepath}/{response.get("name", "")}.json'
        os.makedirs(filepath, exist_ok=True)

        with open(filename, mode='w', encoding='utf-8-sig') as f:
            json.dump(response, f, ensure_ascii=True, indent=4)

        return result


    def create_dataflow(
                self, 
                workspace_id: str = '', 
                dataflow_content: Dict = '') -> Dict:
        """
        Creates a new Power BI dataflow in a specified workspace.

        Args:
            workspace_id (str): workspace id where dataflow will be created.
            dataflow_content (Dict): dataflow json with all details from it.

        Returns:
            Dict: status message.
        """

        # If both, user and workspace if are provided...
        if (dataflow_content != '') & (workspace_id != ''):

            request_url = self.main_url + f'/groups/{workspace_id}/imports?datasetDisplayName=model.json&nameConflit=Ignore'

            body = {
                'value': json.dumps(dataflow_content, ensure_ascii=True)
            }
            
            # Make the request
            r = requests.post(url=request_url, headers=self.headers, files=body)

            # Get HTTP status and content
            status = r.status_code

            # If success...
            if status in (200, 202):
                return {'message': 'Success'}
            
            else:                
                
                try:
                    # If any error happens, return message.
                    response = json.loads(r.content)
                    error_message = response['error']

                except Exception:
                    return {'message': 'Error reading JSON response'}
                
                return {'message': {'error': error_message, 'content': response}}

        else:
            return {'message': 'Missing parameters, please check.'}


    def delete_dataflow(
                    self, 
                    workspace_id: str = '', 
                    dataflow_id: str = '',
                    type: str = 'pbi') -> Dict:
            """
            Deletes a Power BI dataflow from a specified workspace.

            Args:
                workspace_id (str): workspace id where dataflow will be deleted.
                dataflow_id (str): dataflow id to be deleted.

            Returns:
                Dict: status message.
            """
            # If workspace ID was not informed, return error message...
            if workspace_id == '':
                return {'message': 'Missing workspace id, please check.', 'content': ''}
            
            # If dataflow ID was not informed, return error message...
            if dataflow_id == '':
                return {'message': 'Missing dataflow id, please check.', 'content': ''}
            

            if type not in ('pbi', 'fabric'):
                return {'message': 'Type must be "pbi" or "fabric".', 'content': ''}
            
            # Main URL
            elif type == 'pbi':
                request_url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}'
            elif type == 'fabric':
                request_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows/{dataflow_id}'
            else:
                return {'message': 'Type must be "pbi" or "fabric".', 'content': ''} # Just as fallback, it won't reach here.

            
            # Make the request
            r = requests.delete(url=request_url, headers=self.headers)

            # Get HTTP status and content
            status = r.status_code

            # If success...
            if status in (200, 202):
                return {'message': 'Success'}
            
            else:                
                
                try:
                    # If any error happens, return message.
                    print(r.text)
                    response = json.loads(r.content)
                    error_message = response['error']

                except Exception:
                    return {'message': 'Error reading JSON response'}
                
                return {'message': {'error': error_message, 'content': response}}
            

    def export_dataflow_json(self, workspace_id: str = '', dataflow_id: str = '', dataflow_name: str = '') -> Dict:
        """
        Exports the JSON definition of a Power BI dataflow.

        Args:
            workspace_id (str, optional): workspace id where the dataflow resides.
            dataflow_id (str, optional): dataflow id to get the details.
            dataflow_name (str, optional): name to save the exported JSON file.

        Returns:
            Dict: status message and content.
        """
        result = self._get_dataflow_pbi_definition(workspace_id, dataflow_id)

        if result.get('message') != 'Success':
            return result

        response = result['content']
        response['pbi:mashup']['allowNativeQueries'] = False

        # Save to json file
        filename = f'{self.dataflows_dir}/prod backup/{dataflow_name}.json'

        with open(filename, mode='w', encoding='utf-8-sig') as f:
            json.dump(response, f, ensure_ascii=True, indent=4)

        return {'message': 'Success', 'content': response}

    def get_dataflow_gen2_definition(
        self,
        workspace_id: str,
        dataflow_id: str,
        verbose: bool = True,
        on_rate_limit: Optional[Callable[[float], None]] = None,
    ) -> Dict:
        """
        Gets the definition of a Dataflow Gen2 (CI/CD) from a specified workspace.
        Only Dataflow Gen2 (CI/CD / native Fabric) items support definition export.
        Standard Dataflow Gen2 items are not supported.

        Args:
            workspace_id (str): The ID of the workspace where the Dataflow Gen2 resides.
            dataflow_id (str): The ID of the Dataflow Gen2 to retrieve the definition for.
            verbose (bool): Print per-dataflow progress. Defaults to True.

        Returns:
            Dict: A dictionary containing the status ('Success' or error) and the Dataflow Gen2 definition content.
        """
        api_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows/{dataflow_id}/getDefinition'

        if verbose:
            print(f"Extracting definition for dataflow {dataflow_id} from workspace {workspace_id}...")
        response = self._request_with_retry(
            'POST',
            api_url,
            headers=self.headers,
            log_retries=verbose,
            on_rate_limit=on_rate_limit,
        )

        if response.status_code == 200:
            definition = response.json()
            if verbose:
                print("Successfully extracted Dataflow Gen2 definition.")
            return {'message': 'Success', 'content': definition}
        else:
            # getDefinition only works for Dataflow Gen2 (CI/CD / native Fabric).
            # Standard Dataflow Gen2 items return an error here.
            error_data = response.json() if response.headers.get('content-type', '').startswith('application/json') else {}
            error_code = error_data.get('errorCode', '')

            if response.status_code == 400 or error_code == 'UnknownError':
                return {
                    'message': {
                        'error': 'This dataflow does not support definition export. '
                                 'Only Dataflow Gen2 (CI/CD) items created via the native Fabric experience support this operation. '
                                 'Standard Dataflow Gen2 items are not supported.',
                        'status_code': response.status_code
                    }
                }

            error_message = response.text
            if verbose:
                print(f"Error getting Dataflow Gen2 definition: {response.status_code} - {error_message}")
            return {'message': {'error': error_message, 'status_code': response.status_code}}
        

    def create_dataflow_gen2_from_definition(self, workspace_id: str, display_name: str, definition: Dict) -> Dict:
        """
        Creates a new Dataflow Gen2 in a specified workspace from a given definition.

        Args:
            workspace_id (str): The ID of the target workspace where the Dataflow Gen2 will be created.
            display_name (str): The display name for the new Dataflow Gen2.
            definition (Dict): The complete JSON definition of the Dataflow Gen2 (obtained from get_dataflow_gen2_definition).

        Returns:
            Dict: A dictionary containing the status ('Success' or error) and the details of the newly created Dataflow Gen2.
        """
        api_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows'
        
        payload = {
            "displayName": display_name,
            "description": "",
            "definition": definition['definition']
        }
        
        print(f"Creating Dataflow Gen2 '{display_name}' in workspace {workspace_id}...")
        response = requests.post(api_url, headers=self.headers, json=payload)
        
        if response.status_code == 201:
            new_item = response.json()
            print(f"Successfully created Dataflow Gen2. New Item ID: {new_item['id']}")
            return {'message': 'Success', 'content': new_item}
        elif response.status_code == 400 and 'ItemDisplayNameAlreadyInUse' in response.text:
            error_message = response.text
            print(f"Error creating Dataflow Gen2: {response.status_code} - {error_message}")
            print('Use update method instead.')
            return {'message': {'error': error_message, 'status_code': response.status_code}}
        else:
            error_message = response.text
            print(f"Error creating Dataflow Gen2: {response.status_code} - {error_message}")
            return {'message': {'error': error_message, 'status_code': response.status_code}}
        

    def update_dataflow_gen2_from_definition(self, workspace_id: str, dataflow_id: str, display_name: str, definition: Dict) -> Dict:
        """
        Updates an existing Dataflow Gen2 in a specified workspace with a new definition.

        Args:
            workspace_id (str): The ID of the workspace where the Dataflow Gen2 resides.
            dataflow_id (str): The ID of the Dataflow Gen2 to update.
            display_name (str): The new display name for the Dataflow Gen2 (can be the same as current).
            definition (Dict): The complete JSON definition of the Dataflow Gen2 (obtained from get_dataflow_gen2_definition).

        Returns:
            Dict: A dictionary containing the status ('Success' or error) and the details of the updated Dataflow Gen2.
        """
        api_url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/dataflows/{dataflow_id}/updateDefinition?updateMetadata=true'
        
        payload = {
            "definition": definition['definition']
        }
        
        print(f"Updating Dataflow Gen2 '{display_name}' (ID: {dataflow_id}) in workspace {workspace_id}...")
        response = requests.post(api_url, headers=self.headers, json=payload)

        if response.status_code in (200, 202):
            if response.content:
                updated_item = response.json()
            else:
                updated_item = {'id': dataflow_id, 'displayName': display_name}
            print(f"Successfully updated Dataflow Gen2. Item ID: {updated_item['id']}")
            return {'message': 'Success', 'content': updated_item}
        else:
            error_message = response.text
            print(f"Error updating Dataflow Gen2: {response.status_code} - {error_message}")
            return {'message': {'error': error_message, 'status_code': response.status_code}}


    def update_compute_engine_settings(self, workspace_id: str, dataflow_id: str, settings: Dict = None) -> Dict:
        """
        Updates the computeEngineSettings of a Dataflow Gen2 CI/CD (native Fabric) item.
        Only works for Dataflow Gen2 (CI/CD) items.

        Args:
            workspace_id (str): The ID of the workspace where the Dataflow Gen2 resides.
            dataflow_id (str): The ID of the Dataflow Gen2 to update.
            settings (Dict, optional): Custom compute engine settings. If not provided,
                uses the default configuration.

        Returns:
            Dict: status message and content of the updated dataflow.
        """
        # Validate settings using Pydantic if provided
        if settings is not None:
            try:
                validated = ComputeEngineSettingsModel(**settings)
                settings = validated.model_dump(exclude_unset=True)
            except Exception as e:
                return {'message': {'error': f'Invalid compute engine settings: {e}'}}

        # Fetch current definition
        definition_result = self.get_dataflow_gen2_definition(workspace_id, dataflow_id)
        if definition_result.get('message') != 'Success':
            # Not a CI/CD Gen2.1 dataflow or error fetching
            return {
                'message': {
                    'error': 'This dataflow is not a Dataflow Gen2 CI/CD or could not retrieve its definition.',
                    'details': definition_result.get('message')
                }
            }

        definition = definition_result['content']
        display_name = self.get_dataflow_name(workspace_id, dataflow_id) or 'dataflow'

        # Modify computeEngineSettings in queryMetadata.json
        parts = definition.get('definition', {}).get('parts', [])
        patched = False

        for part in parts:
            if part.get('path') == 'queryMetadata.json':
                payload = part.get('payload')
                if payload:
                    try:
                        metadata_bytes = base64.b64decode(payload)
                        try:
                            decoded_str = metadata_bytes.decode('utf-8-sig')
                        except UnicodeDecodeError:
                            decoded_str = metadata_bytes.decode('utf-8', errors='replace')
                        
                        metadata = json.loads(decoded_str)
                        
                        current_engine_settings = metadata.get('computeEngineSettings', {})
                        new_engine_settings = {}
                        
                        # Keep both old and new keys allowed in the schema
                        allowed_keys = [
                            "allowFastCopy",
                            "allowPartitionedCompute",
                            "allowModernEvaluationEngine",
                            "enableVorder",
                            "enableOptimizedCopyToLakehouse",
                            "maxConcurrency"
                        ]
                        for key in allowed_keys:
                            if key in current_engine_settings:
                                new_engine_settings[key] = current_engine_settings[key]
                        
                        if settings is not None:
                            # Update existing settings with user-provided settings
                            for k, v in settings.items():
                                new_engine_settings[k] = v
                            
                            # If maxConcurrency is not in settings, remove it
                            if 'maxConcurrency' not in settings:
                                new_engine_settings.pop('maxConcurrency', None)
                        else:
                            # Default settings if none provided (without maxConcurrency)
                            new_engine_settings = {
                                "allowFastCopy": False,
                                "allowPartitionedCompute": True,
                                "allowModernEvaluationEngine": True,
                                "enableVorder": False,
                                "enableOptimizedCopyToLakehouse": True
                            }
                        
                        metadata['computeEngineSettings'] = new_engine_settings
                        
                        # Minify and encode
                        updated_bytes = json.dumps(metadata, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
                        part['payload'] = base64.b64encode(updated_bytes).decode('utf-8')
                        patched = True
                    except Exception as e:
                        return {'message': {'error': f'Failed to patch queryMetadata.json: {e}'}}
                break

        if not patched:
            return {'message': {'error': 'queryMetadata.json not found in dataflow definition.'}}

        # Call update_dataflow_gen2_from_definition to save changes
        return self.update_dataflow_gen2_from_definition(workspace_id, dataflow_id, display_name, definition)


    def _rewrite_data_destination_queries(self, m_code: str, destination_type: str,
                                           destination_workspace_id: str,
                                           destination_item_id: str) -> str:
        """
        Rewrites all _DataDestination queries in M code to point to a new destination type.
        Preserves the table name from each existing _DataDestination query.
        Works for both standard format (with NavigationTable.CreateTableOnDemand)
        and CI/CD format (without wrapper).

        Args:
            m_code: The M (Power Query) code string.
            destination_type: Target destination - 'Lakehouse' or 'Warehouse'.
            destination_workspace_id: Workspace ID of the target destination.
            destination_item_id: Item ID of the target (lakehouseId or warehouseId).

        Returns:
            Modified M code with rewritten _DataDestination queries.
        """
        def replace_match(match):
            full_match = match.group(0)
            query_name = match.group(1)

            # Extract table name from existing query
            # Use word boundaries to avoid matching workspaceId, lakehouseId, warehouseId, ItemKind
            table_match = re.search(r'\b(?:Id|Item)\b\s*=\s*"([^"]+)"', full_match)
            table_name = table_match.group(1) if table_match else query_name

            if destination_type.lower() == 'warehouse':
                return (
                    f'shared {query_name}_DataDestination = let\r\n'
                    f'  Pattern = Fabric.Warehouse([CreateNavigationProperties = false, HierarchicalNavigation = null]),\r\n'
                    f'  Navigation_1 = Pattern{{[workspaceId = "{destination_workspace_id}"]}}[Data],\r\n'
                    f'  Navigation_2 = Navigation_1{{[warehouseId = "{destination_item_id}"]}}[Data],\r\n'
                    f'  TableNavigation = Navigation_2{{[Item = "{table_name}", Schema = "dbo"]}}?[Data]?\r\n'
                    f'in\r\n'
                    f'  TableNavigation;\r\n'
                )
            else:  # lakehouse
                return (
                    f'shared {query_name}_DataDestination = let\r\n'
                    f'  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = null]),\r\n'
                    f'  Navigation_1 = Pattern{{[workspaceId = "{destination_workspace_id}"]}}[Data],\r\n'
                    f'  Navigation_2 = Navigation_1{{[lakehouseId = "{destination_item_id}"]}}[Data],\r\n'
                    f'  TableNavigation = Navigation_2{{[Id = "{table_name}", ItemKind = "Table"]}}?[Data]?\r\n'
                    f'in\r\n'
                    f'  TableNavigation;\r\n'
                )

        pattern = r'shared\s+(\w+)_DataDestination\s*=\s*let[\s\S]*?;\r?\n'
        return re.sub(pattern, replace_match, m_code)


    def _update_destination_connections(self, connections: list, destination_type: str) -> list:
        """
        Updates connection entries to match the new destination type.
        Replaces Lakehouse/Warehouse connection entries with the target type.

        Args:
            connections: List of connection dicts (connectionOverrides, trustedConnections, or CI/CD connections).
            destination_type: Target destination - 'Lakehouse' or 'Warehouse'.

        Returns:
            Updated connections list.
        """
        source_types = ('Lakehouse', 'Warehouse')
        target = 'Lakehouse' if destination_type.lower() == 'lakehouse' else 'Warehouse'

        updated = []
        for conn in connections:
            conn = dict(conn)  # Shallow copy to avoid mutating original
            if conn.get('kind') in source_types:
                conn['kind'] = target
                conn['path'] = target
                if 'connectionName' in conn:
                    conn['connectionName'] = json.dumps({"kind": target, "path": target})
            updated.append(conn)
        return updated


    def _get_lakehouse_table_columns(self, workspace_id: str, lakehouse_id: str, table_name: str) -> List[str]:
        """
        Fetch column names for a table in a Fabric Lakehouse via REST API.

        Args:
            workspace_id: Workspace ID where the Lakehouse resides.
            lakehouse_id: Lakehouse ID.
            table_name: Name of the table.

        Returns:
            List of column names, or empty list if the table is not found.
        """
        url = f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}/lakehouses/{lakehouse_id}/tables'
        r = requests.get(url=url, headers=self.headers)

        if r.status_code == 200:
            response = r.json()
            tables = response.get('data', response.get('value', []))
            for table in tables:
                if table.get('name') == table_name:
                    return [col['name'] for col in table.get('columns', [])]
        return []


    def _parse_cicd_mashup(self, m_code: str) -> Dict:
        """
        Parse CI/CD mashup.pq into structured components.

        Returns:
            Dict with: header, section, data_queries, source_queries, dest_queries.
            Each query is a dict with: name, body, annotation.
            Returns None if the M code cannot be parsed.
        """
        # Extract header and section line
        section_match = re.search(r'(section\s+\w+;)\r?\n', m_code)
        if not section_match:
            return None

        header_line = m_code[:section_match.start()].strip()
        section_line = section_match.group(1)
        queries_text = m_code[section_match.end():]

        # Match query blocks: optional annotation line + shared query_name = let ... in ... ;
        block_pattern = r'(\[[^\n]*\]\r?\n)?(shared\s+(\w+)\s*=\s*let\b[\s\S]*?;\r?\n?)'
        matches = list(re.finditer(block_pattern, queries_text))

        data_queries = []
        source_queries = []
        dest_queries = []

        for match in matches:
            annotation = match.group(1) or ''
            full_query = match.group(2)
            query_name = match.group(3)

            if query_name == 'DefaultDestination' or query_name.endswith('_DataDestination'):
                dest_queries.append({'name': query_name, 'body': full_query, 'annotation': annotation})
            elif 'BindToDefaultDestination' in annotation or 'DataDestinations' in annotation:
                data_queries.append({'name': query_name, 'body': full_query, 'annotation': annotation})
            else:
                source_queries.append({'name': query_name, 'body': full_query, 'annotation': annotation})

        return {
            'header': header_line,
            'section': section_line,
            'data_queries': data_queries,
            'source_queries': source_queries,
            'dest_queries': dest_queries
        }


    def _extract_current_destination_info(self, dest_queries: list) -> Dict:
        """
        Extract current destination type and IDs from destination queries.

        Returns:
            Dict with: type ('lakehouse', 'warehouse', or 'unknown'), workspace_id, item_id.
        """
        for dq in dest_queries:
            body = dq['body']
            ws_match = re.search(r'workspaceId\s*=\s*"([^"]+)"', body)

            if 'Lakehouse.Contents' in body:
                lh_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', body)
                return {
                    'type': 'lakehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': lh_match.group(1) if lh_match else ''
                }
            elif 'Fabric.Warehouse' in body:
                wh_match = re.search(r'warehouseId\s*=\s*"([^"]+)"', body)
                dn_match = re.search(r'displayName\s*=\s*"([^"]+)"', body)
                return {
                    'type': 'warehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': wh_match.group(1) if wh_match else (dn_match.group(1) if dn_match else '')
                }

        return {'type': 'unknown', 'workspace_id': '', 'item_id': ''}


    def _build_warehouse_annotation(self, query_name: str, columns: List[str],
                                    update_method: str = 'Replace') -> str:
        """Build a manual destination annotation with the source write method."""
        def escape_m(value: str) -> str:
            return value.replace('"', '""')

        mappings = ', '.join(
            f'[SourceColumnName = "{escape_m(col)}", '
            f'DestinationColumnName = "{escape_m(col)}"]'
            for col in columns
        )
        return (
            f'[DataDestinations = {{[Definition = [Kind = "Reference", '
            f'QueryName = "{query_name}_DataDestination", IsNewTarget = true], '
            f'Settings = [Kind = "Manual", AllowCreation = true, '
            f'ColumnSettings = [Mappings = {{{mappings}}}], '
            f'DynamicSchema = false, UpdateMethod = [Kind = "{update_method}"], '
            f'TypeSettings = [Kind = "Table"]]]}}]'
        )


    def _build_warehouse_dest_query(self, query_name: str, destination_workspace_id: str,
                                     destination_item_id: str) -> str:
        """Build a shared X_DataDestination M query for Warehouse destination."""
        return (
            f'shared {query_name}_DataDestination = let\r\n'
            f'  Pattern = Fabric.Warehouse([CreateNavigationProperties = false, HierarchicalNavigation = null]),\r\n'
            f'  Navigation_1 = Pattern{{[workspaceId = "{destination_workspace_id}"]}}[Data],\r\n'
            f'  Navigation_2 = Navigation_1{{[warehouseId = "{destination_item_id}"]}}[Data],\r\n'
            f'  TableNavigation = Navigation_2{{[Item = "{query_name}", Schema = "dbo"]}}?[Data]?\r\n'
            f'in\r\n'
            f'  TableNavigation;\r\n'
        )


    def _build_lakehouse_default_dest(self, destination_workspace_id: str,
                                       destination_item_id: str) -> str:
        """Build the shared DefaultDestination M query for Lakehouse destination."""
        return (
            f'shared DefaultDestination = let\r\n'
            f'  Source = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),\r\n'
            f'  #"Navigation 1" = Source{{[workspaceId = "{destination_workspace_id}"]}}[Data],\r\n'
            f'  #"Navigation 2" = #"Navigation 1"{{[lakehouseId = "{destination_item_id}"]}}[Data]\r\n'
            f'in\r\n'
            f'  #"Navigation 2";\r\n'
        )


    def _change_data_destination(self, definition: Dict, destination_type: str,
                                 destination_workspace_id: str, destination_item_id: str) -> Dict:
        """
        Internal method that changes the data destination of a dataflow definition dict.

        Handles both CI/CD (Fabric API) and standard (PBI API) formats.
        For CI/CD format, supports both DefaultDestination and per-query _DataDestination patterns.

        When target is Lakehouse: outputs DefaultDestination pattern (automatic mapping).
        When target is Warehouse: outputs per-query _DataDestination pattern (manual column mappings).

        Args:
            definition: The dataflow definition dict (standard or CI/CD format).
            destination_type: Target destination type - 'Lakehouse' or 'Warehouse'.
            destination_workspace_id: Workspace ID where the target Lakehouse/Warehouse resides.
            destination_item_id: The ID of the target Lakehouse or Warehouse.

        Returns:
            Dict: A deep copy of the definition with updated data destinations.
        """
        if destination_type.lower() not in ('lakehouse', 'warehouse'):
            return {'message': 'destination_type must be "Lakehouse" or "Warehouse".', 'content': ''}

        # Detect format
        is_cicd = 'definition' in definition and 'parts' in definition.get('definition', {})
        is_standard = 'pbi:mashup' in definition

        if not is_cicd and not is_standard:
            return {'message': 'Unrecognized definition format. Expected standard (PBI API) or CI/CD (Fabric API) format.', 'content': ''}

        if is_standard:
            return self._change_standard_data_destination(
                definition, destination_type, destination_workspace_id, destination_item_id
            )
        else:
            return self._change_cicd_data_destination(
                definition, destination_type, destination_workspace_id, destination_item_id
            )


    def _change_standard_data_destination(self, definition: Dict, destination_type: str,
                                           destination_workspace_id: str, destination_item_id: str) -> Dict:
        """Handle data destination change for standard (PBI API) format definitions."""
        m_code = definition.get('pbi:mashup', {}).get('document', '')

        # Check if already set to target
        if m_code:
            current_type, current_item_id = self._detect_current_dest_from_mcode(m_code)
            if current_type == destination_type.lower() and current_item_id == destination_item_id:
                return {'message': f'Data destination is already set to {destination_type} with item ID {destination_item_id}. No changes needed.', 'content': definition}

        result = copy.deepcopy(definition)
        mashup = result.get('pbi:mashup', {})
        document = mashup.get('document', '')

        if not document:
            return {'message': 'No mashup document found in definition.', 'content': ''}

        mashup['document'] = self._rewrite_data_destination_queries(
            document, destination_type, destination_workspace_id, destination_item_id
        )
        if 'connectionOverrides' in mashup:
            mashup['connectionOverrides'] = self._update_destination_connections(
                mashup['connectionOverrides'], destination_type
            )
        if 'trustedConnections' in mashup:
            mashup['trustedConnections'] = self._update_destination_connections(
                mashup['trustedConnections'], destination_type
            )
        return result


    def _detect_current_dest_from_mcode(self, m_code: str):
        """Detect current destination type and item ID from M code. Returns (type, item_id)."""
        if re.search(r'Fabric\.Warehouse\(', m_code):
            id_match = re.search(r'warehouseId\s*=\s*"([^"]+)"', m_code)
            return 'warehouse', id_match.group(1) if id_match else None
        elif re.search(r'Lakehouse\.Contents\(', m_code):
            id_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', m_code)
            return 'lakehouse', id_match.group(1) if id_match else None
        return None, None


    def _change_cicd_data_destination(self, definition: Dict, destination_type: str,
                                       destination_workspace_id: str, destination_item_id: str) -> Dict:
        """
        Handle data destination change for CI/CD (Fabric API) format definitions.

        Supports both DefaultDestination and per-query _DataDestination input patterns.
        Outputs DefaultDestination for Lakehouse, per-query _DataDestination for Warehouse.
        """
        result = copy.deepcopy(definition)
        parts = result['definition']['parts']

        # Extract mashup.pq and queryMetadata.json
        m_code = ''
        metadata = {}
        for part in parts:
            if part['path'] == 'mashup.pq':
                m_code = base64.b64decode(part['payload']).decode('utf-8')
            elif part['path'] == 'queryMetadata.json':
                metadata = json.loads(base64.b64decode(part['payload']).decode('utf-8'))

        if not m_code:
            return {'message': 'No mashup.pq found in definition.', 'content': ''}

        # Parse the M code into components
        parsed = self._parse_cicd_mashup(m_code)
        if not parsed:
            return {'message': 'Could not parse mashup.pq.', 'content': ''}

        data_queries = parsed['data_queries']
        dest_queries = parsed['dest_queries']

        if not data_queries:
            return {'message': 'No data queries with destinations found in mashup.pq.', 'content': ''}

        # Get current destination info and check if already the same
        current_dest = self._extract_current_destination_info(dest_queries)
        if current_dest['type'] == destination_type.lower() and current_dest['item_id'] == destination_item_id:
            return {
                'message': f'Data destination is already set to {destination_type} with item ID {destination_item_id}. No changes needed.',
                'content': definition
            }

        # Extract staging definition from current header
        staging_match = re.search(r'StagingDefinition\s*=\s*\[[^\]]*\]', parsed['header'])
        staging_def = staging_match.group(0) if staging_match else 'StagingDefinition = [Kind = "FastCopy"]'

        # Build new M code and update queryMetadata based on target type
        if destination_type.lower() == 'warehouse':
            new_m_code, metadata = self._build_warehouse_cicd(
                parsed, metadata, staging_def, current_dest,
                destination_workspace_id, destination_item_id
            )
        else:
            new_m_code, metadata = self._build_lakehouse_cicd(
                parsed, metadata, staging_def,
                destination_workspace_id, destination_item_id
            )

        # Encode and update parts
        for part in parts:
            if part['path'] == 'mashup.pq':
                part['payload'] = base64.b64encode(new_m_code.encode('utf-8')).decode('utf-8')
            elif part['path'] == 'queryMetadata.json':
                part['payload'] = base64.b64encode(
                    json.dumps(metadata, indent=2).encode('utf-8')
                ).decode('utf-8')

        return result


    def _build_warehouse_cicd(self, parsed: Dict, metadata: Dict, staging_def: str,
                               current_dest: Dict, destination_workspace_id: str,
                               destination_item_id: str):
        """
        Build warehouse CI/CD mashup.pq and update queryMetadata for warehouse destination.

        Returns:
            Tuple of (new_m_code, updated_metadata).
        """
        data_queries = parsed['data_queries']
        source_queries = parsed['source_queries']

        # Get column names for each data query table
        columns_per_query = {}
        if current_dest['type'] == 'lakehouse' and current_dest['workspace_id'] and current_dest['item_id']:
            print("Fetching table columns from current Lakehouse destination...")
            for q in data_queries:
                columns = self._get_lakehouse_table_columns(
                    current_dest['workspace_id'], current_dest['item_id'], q['name']
                )
                if columns:
                    columns_per_query[q['name']] = columns
                else:
                    print(f"  Warning: Could not fetch columns for table '{q['name']}'. Skipping column mappings.")
        elif current_dest['type'] == 'warehouse':
            # Extract column mappings from existing DataDestinations annotations
            for q in data_queries:
                cols = re.findall(r'SourceColumnName\s*=\s*"([^"]+)"', q['annotation'])
                if cols:
                    columns_per_query[q['name']] = cols

        # Build header (no DefaultOutputDestinationSettings for warehouse)
        new_header = f'[{staging_def}]'

        # Build M code
        new_m_code = new_header + '\r\n'
        new_m_code += parsed['section'] + '\r\n'

        # Data queries with DataDestinations annotations
        for q in data_queries:
            columns = columns_per_query.get(q['name'], [])
            if columns:
                annotation = self._build_warehouse_annotation(q['name'], columns)
                new_m_code += annotation + '\r\n'
            new_m_code += q['body']
            if not q['body'].endswith('\n'):
                new_m_code += '\r\n'

        # Source queries (preserve as-is)
        for q in source_queries:
            if q['annotation']:
                new_m_code += q['annotation']
            new_m_code += q['body']
            if not q['body'].endswith('\n'):
                new_m_code += '\r\n'

        # _DataDestination queries for each data query
        for q in data_queries:
            new_m_code += self._build_warehouse_dest_query(
                q['name'], destination_workspace_id, destination_item_id
            )

        # Update queryMetadata
        queries_meta = metadata.get('queriesMetadata', {})

        # Remove DefaultDestination entry if present
        queries_meta.pop('DefaultDestination', None)

        # Remove loadEnabled from data queries (warehouse doesn't use it)
        for q in data_queries:
            if q['name'] in queries_meta:
                queries_meta[q['name']].pop('loadEnabled', None)

        # Add _DataDestination entries for each data query
        for q in data_queries:
            dest_name = f"{q['name']}_DataDestination"
            if dest_name not in queries_meta:
                queries_meta[dest_name] = {
                    'queryId': str(uuid.uuid4()),
                    'queryName': dest_name,
                    'isHidden': True,
                    'loadEnabled': False
                }

        # Update connections: ensure Warehouse connection exists
        connections = metadata.get('connections', [])
        has_warehouse = any(c.get('kind') == 'Warehouse' for c in connections)
        if not has_warehouse:
            connections.append({'path': 'Warehouse', 'kind': 'Warehouse'})
        # Remove Lakehouse connection if switching from Lakehouse
        connections = [c for c in connections if c.get('kind') != 'Lakehouse']
        metadata['connections'] = connections
        metadata['queriesMetadata'] = queries_meta

        return new_m_code, metadata


    def _build_lakehouse_cicd(self, parsed: Dict, metadata: Dict, staging_def: str,
                               destination_workspace_id: str, destination_item_id: str):
        """
        Build lakehouse CI/CD mashup.pq and update queryMetadata for lakehouse destination.

        Returns:
            Tuple of (new_m_code, updated_metadata).
        """
        data_queries = parsed['data_queries']
        source_queries = parsed['source_queries']

        # Build header with DefaultOutputDestinationSettings
        new_header = (
            f'[DefaultOutputDestinationSettings = [DestinationDefinition = '
            f'[Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], '
            f'UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], '
            f'{staging_def}]'
        )

        # Build M code
        new_m_code = new_header + '\r\n'
        new_m_code += parsed['section'] + '\r\n'

        # Data queries with BindToDefaultDestination
        for q in data_queries:
            new_m_code += '[BindToDefaultDestination = true]\r\n'
            new_m_code += q['body']
            if not q['body'].endswith('\n'):
                new_m_code += '\r\n'

        # Source queries (preserve as-is)
        for q in source_queries:
            if q['annotation']:
                new_m_code += q['annotation']
            new_m_code += q['body']
            if not q['body'].endswith('\n'):
                new_m_code += '\r\n'

        # DefaultDestination query
        new_m_code += self._build_lakehouse_default_dest(
            destination_workspace_id, destination_item_id
        )

        # Update queryMetadata
        queries_meta = metadata.get('queriesMetadata', {})

        # Remove _DataDestination entries
        dest_names = [f"{q['name']}_DataDestination" for q in data_queries]
        for name in dest_names:
            queries_meta.pop(name, None)

        # Set data queries loadEnabled to false
        for q in data_queries:
            if q['name'] in queries_meta:
                queries_meta[q['name']]['loadEnabled'] = False

        # Add DefaultDestination entry
        if 'DefaultDestination' not in queries_meta:
            queries_meta['DefaultDestination'] = {
                'queryId': str(uuid.uuid4()),
                'queryName': 'DefaultDestination',
                'isHidden': True,
                'loadEnabled': False
            }

        # Update connections: ensure Lakehouse connection, remove Warehouse
        connections = metadata.get('connections', [])
        connections = [c for c in connections if c.get('kind') != 'Warehouse']
        has_lakehouse = any(c.get('kind') == 'Lakehouse' for c in connections)
        if not has_lakehouse:
            connections.append({'path': 'Lakehouse', 'kind': 'Lakehouse'})
        metadata['connections'] = connections
        metadata['queriesMetadata'] = queries_meta

        return new_m_code, metadata


    def get_data_destinations(
        self,
        workspace_id: str,
        dataflow_id: str,
        source: Optional[str] = None,
        verbose: bool = True,
        on_rate_limit: Optional[Callable[[float], None]] = None,
    ) -> Dict:
        """
        Gets the data destination details for each table in a dataflow.

        Fetches the dataflow definition (CI/CD first, then standard) and extracts
        which tables have a data destination configured, the destination type
        (Lakehouse or Warehouse), and the column mappings (for Warehouse with manual mappings).

        Args:
            workspace_id: The workspace ID where the dataflow resides.
            dataflow_id: The dataflow ID.
            source: Source returned by :meth:`list_dataflows`. Uses the known
                API route directly when it is ``pbi`` or ``fabric``.
            verbose: Print definition extraction progress. Defaults to True.
            on_rate_limit: Called with the retry delay for each HTTP 429.

        Returns:
            Dict: 'message' and 'content' (list of dicts with keys:
                name, destination_type, workspace_id, item_id, sql_schema,
                mapping_type ('Automatic' or 'Manual'),
                columns (list of {source, destination} dicts, empty for automatic mappings)).
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}
        if dataflow_id == '':
            return {'message': 'Missing dataflow id, please check.', 'content': ''}

        cicd_result = None
        if source != 'pbi':
            cicd_result = self.get_dataflow_gen2_definition(
                workspace_id,
                dataflow_id,
                verbose=verbose,
                on_rate_limit=on_rate_limit,
            )
            if cicd_result.get('message') == 'Success':
                return self._get_data_destinations_cicd(cicd_result['content'])
            if source == 'fabric':
                return {
                    'message': f'Failed to fetch Dataflow Gen2 definition: {cicd_result.get("message")}',
                    'content': '',
                }

        pbi_result = self._get_dataflow_pbi_definition(
            workspace_id,
            dataflow_id,
            log_retries=verbose,
            on_rate_limit=on_rate_limit,
        )
        if pbi_result.get('message') == 'Success':
            return self._get_data_destinations_standard(pbi_result['content'])

        cicd_message = cicd_result.get('message') if cicd_result else 'not attempted'
        return {
            'message': (
                'Failed to fetch dataflow definition. '
                f'CI/CD: {cicd_message}. PBI: {pbi_result.get("message")}'
            ),
            'content': '',
        }


    def get_workspace_data_destinations(
        self,
        workspace_id: str,
        max_workers: int = 4,
    ) -> Dict:
        """Get destination tables for every dataflow in a workspace.

        Uses :meth:`list_dataflows` as the source of truth for the workspace,
        then obtains each dataflow's destinations concurrently. Requests share
        the hardcoded 200 requests-per-minute pace and retry 429 responses, so
        increasing ``max_workers`` does not bypass API throttling.

        Args:
            workspace_id: The workspace ID to inventory.
            max_workers: Maximum concurrent definition lookups. Defaults to 4.

        Returns:
            Dict with ``content`` containing one item per dataflow. Each item
            has the source ``dataflow`` record, ``tables`` with destination
            details, and ``error`` when that dataflow could not be inspected.
            The message is ``Success`` when all dataflows were inspected or
            ``Partial success`` when one or more definition lookups failed.
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}
        if max_workers < 1:
            return {'message': 'max_workers must be at least 1.', 'content': ''}

        dataflows_result = self.list_dataflows(workspace_id)
        if dataflows_result.get('message') != 'Success':
            return {
                'message': dataflows_result.get('message'),
                'content': [],
            }

        dataflows = dataflows_result.get('content', [])
        results = [None] * len(dataflows)
        progress_lock = Lock()
        progress = {'completed': 0}

        def report_rate_limit(_retry_delay: float) -> None:
            with progress_lock:
                print(
                    f'\n{progress["completed"]} processados até então, '
                    'aguardando rate limit...',
                    flush=True,
                )

        def inspect_dataflow(index: int, dataflow: Dict) -> tuple[int, Dict]:
            dataflow_id = dataflow.get('id') or dataflow.get('objectId')
            result = {
                'dataflow': dataflow,
                'tables': [],
            }
            if not dataflow_id:
                result['error'] = 'Dataflow record has no id.'
                return index, result

            try:
                destinations_result = self.get_data_destinations(
                    workspace_id,
                    dataflow_id,
                    source=dataflow.get('source'),
                    verbose=False,
                    on_rate_limit=report_rate_limit,
                )
            except Exception as error:
                result['error'] = str(error)
                return index, result

            if destinations_result.get('message') == 'Success':
                result['tables'] = destinations_result.get('content', [])
            else:
                result['error'] = destinations_result.get('message')
            return index, result

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(inspect_dataflow, index, dataflow)
                for index, dataflow in enumerate(dataflows)
            ]
            for completed, future in enumerate(as_completed(futures), start=1):
                index, result = future.result()
                results[index] = result
                with progress_lock:
                    progress['completed'] = completed
                    print(
                        f'\rExtracted definition from {completed}/{len(dataflows)} '
                        f'dataflows from workspace {workspace_id}...',
                        end='',
                        flush=True,
                    )

        if dataflows:
            print()

        self._export_workspace_dataflow_destinations(workspace_id, results)
        failed = [result for result in results if result.get('error')]
        return {
            'message': 'Partial success' if failed else 'Success',
            'content': results,
        }


    def _export_workspace_dataflow_destinations(
        self,
        workspace_id: str,
        dataflows: List[Dict],
    ) -> pd.DataFrame:
        """Flatten workspace destination results and save them to Excel."""
        metadata = [
            ['dataflow', 'id'],
            ['dataflow', 'name'],
            ['dataflow', 'configuredBy'],
            ['dataflow', 'generation'],
            ['dataflow', 'source'],
        ]
        dataframe = pd.json_normalize(
            dataflows,
            record_path=['tables'],
            meta=metadata,
            record_prefix='table_',
            errors='ignore',
        )
        dataframe.columns = [column.replace('.', '_') for column in dataframe.columns]
        dataflow_columns = [
            column for column in dataframe.columns if column.startswith('dataflow_')
        ]
        destination_columns = [
            column for column in dataframe.columns if not column.startswith('dataflow_')
        ]
        dataframe = dataframe[dataflow_columns + destination_columns]
        filename = f'workspace_dataflow_destinations_{workspace_id}.xlsx'
        dataframe.to_excel(os.path.join(self.dataflows_dir, filename), index=False)
        return dataframe


    def _parse_column_mappings(self, annotation: str) -> List[Dict]:
        """Extract column mappings from a DataDestinations annotation string.

        Returns:
            List of dicts with 'source' and 'destination' keys.
        """
        mappings = []
        for m in re.finditer(
            r'\[SourceColumnName\s*=\s*"([^"]+)",\s*DestinationColumnName\s*=\s*"([^"]+)"\]',
            annotation
        ):
            mappings.append({'source': m.group(1), 'destination': m.group(2)})
        return mappings

    def _parse_mapping_type(self, annotation: str) -> str:
        """Extract mapping type (Manual or Automatic) from a DataDestinations annotation."""
        kind_match = re.search(r'Settings\s*=\s*\[Kind\s*=\s*"(\w+)"', annotation)
        return kind_match.group(1) if kind_match else 'Automatic'

    def _get_data_destinations_cicd(self, definition: Dict) -> Dict:
        """Extract data destination info from a CI/CD dataflow definition."""
        parts = definition.get('definition', {}).get('parts', [])

        m_code = ''
        for part in parts:
            if part['path'] == 'mashup.pq':
                m_code = base64.b64decode(part['payload']).decode('utf-8')
                break

        if not m_code:
            return {'message': 'No mashup.pq found in definition.', 'content': ''}

        parsed = self._parse_cicd_mashup(m_code)
        if not parsed:
            return {'message': 'Could not parse mashup.pq.', 'content': ''}

        data_queries = parsed['data_queries']
        dest_queries = parsed['dest_queries']

        if not data_queries:
            return {'message': 'Success', 'content': []}

        destinations = []

        # Check for DefaultDestination pattern (Lakehouse)
        default_dest = None
        for dq in dest_queries:
            if dq['name'] == 'DefaultDestination':
                default_dest = dq
                break

        dest_map = {dq['name']: dq for dq in dest_queries}
        for q in data_queries:
            annotation = q.get('annotation', '')
            if 'BindToDefaultDestination' in annotation:
                if not default_dest:
                    continue
                body = default_dest['body']
                ws_match = re.search(r'workspaceId\s*=\s*"([^"]+)"', body)
                lh_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', body)
                destinations.append({
                    'name': q['name'],
                    'destination_type': 'Lakehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': lh_match.group(1) if lh_match else '',
                    'sql_schema': None,
                    'mapping_type': 'Automatic',
                    'columns': []
                })
                continue

            dest_key = q['name'] + '_DataDestination'
            if dest_key not in dest_map:
                continue
            body = dest_map[dest_key]['body']
            ws_match = re.search(r'workspaceId\s*=\s*"([^"]+)"', body)
            schema_match = re.search(r'Schema\s*=\s*"([^"]+)"', body)
            mapping_type = self._parse_mapping_type(annotation)
            columns = self._parse_column_mappings(annotation)

            if 'Lakehouse.Contents' in body:
                lh_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', body)
                destinations.append({
                    'name': q['name'],
                    'destination_type': 'Lakehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': lh_match.group(1) if lh_match else '',
                    'sql_schema': schema_match.group(1) if schema_match else None,
                    'mapping_type': mapping_type,
                    'columns': columns
                })
            elif 'Fabric.Warehouse' in body:
                wh_match = re.search(r'warehouseId\s*=\s*"([^"]+)"', body)
                destinations.append({
                    'name': q['name'],
                    'destination_type': 'Warehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': wh_match.group(1) if wh_match else '',
                    'sql_schema': schema_match.group(1) if schema_match else 'dbo',
                    'mapping_type': mapping_type,
                    'columns': columns
                })

        return {'message': 'Success', 'content': destinations}


    def _get_data_destinations_standard(self, definition: Dict) -> Dict:
        """Extract data destination info from a standard (PBI API) dataflow definition."""
        m_code = definition.get('pbi:mashup', {}).get('document', '')
        if not m_code:
            return {'message': 'No mashup document found in definition.', 'content': ''}

        destinations = []

        # Find _DataDestination queries and their associated data query annotations
        # First build a map of annotation per data query
        annotation_pattern = r'(\[DataDestinations[^\n]*\])\r?\n\s*shared\s+(\w+)\s*='
        annotation_map = {}
        for ann_match in re.finditer(annotation_pattern, m_code):
            annotation_map[ann_match.group(2)] = ann_match.group(1)

        # Find _DataDestination queries
        dest_pattern = r'shared\s+(\w+)_DataDestination\s*=\s*let\b([\s\S]*?);\s*'
        for match in re.finditer(dest_pattern, m_code):
            table_name = match.group(1)
            body = match.group(2)
            ws_match = re.search(r'workspaceId\s*=\s*"([^"]+)"', body)
            schema_match = re.search(r'Schema\s*=\s*"([^"]+)"', body)
            annotation = annotation_map.get(table_name, '')
            mapping_type = self._parse_mapping_type(annotation)
            columns = self._parse_column_mappings(annotation)

            if 'Lakehouse.Contents' in body:
                lh_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', body)
                destinations.append({
                    'name': table_name,
                    'destination_type': 'Lakehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': lh_match.group(1) if lh_match else '',
                    'sql_schema': schema_match.group(1) if schema_match else None,
                    'mapping_type': mapping_type,
                    'columns': columns
                })
            elif 'Fabric.Warehouse' in body:
                wh_match = re.search(r'warehouseId\s*=\s*"([^"]+)"', body)
                destinations.append({
                    'name': table_name,
                    'destination_type': 'Warehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': wh_match.group(1) if wh_match else '',
                    'sql_schema': schema_match.group(1) if schema_match else 'dbo',
                    'mapping_type': mapping_type,
                    'columns': columns
                })

        # Default-bound queries may coexist with per-query destinations.
        default_match = re.search(r'shared\s+DefaultDestination\s*=\s*let\b([\s\S]*?);', m_code)
        if default_match:
            body = default_match.group(1)
            ws_match = re.search(r'workspaceId\s*=\s*"([^"]+)"', body)
            lh_match = re.search(r'lakehouseId\s*=\s*"([^"]+)"', body)
            per_query_names = {row['name'] for row in destinations}

            bind_pattern = r'\[BindToDefaultDestination\s*=\s*true\]\s*\n\s*shared\s+(\w+)\s*='
            for bind_match in re.finditer(bind_pattern, m_code):
                if bind_match.group(1) in per_query_names:
                    continue
                destinations.append({
                    'name': bind_match.group(1),
                    'destination_type': 'Lakehouse',
                    'workspace_id': ws_match.group(1) if ws_match else '',
                    'item_id': lh_match.group(1) if lh_match else '',
                    'sql_schema': None,
                    'mapping_type': 'Automatic',
                    'columns': []
                })

        return {'message': 'Success', 'content': destinations}


    def change_data_destination(self, workspace_id: str, dataflow_id: str, destination_type: str,
                                destination_workspace_id: str, destination_item_id: str,
                                mode: str = 'preview', compute_engine_settings: Dict = None) -> Dict:
        """
        Changes the data destination of a dataflow, keeping everything else as-is.

        Fetches the dataflow definition automatically (trying CI/CD format first, then standard),
        then rewrites all _DataDestination queries to point to a new destination type
        (e.g., switch from Lakehouse to Warehouse or vice versa).
        Only queries with an existing data destination (_DataDestination suffix) are affected.

        Args:
            workspace_id: The workspace ID where the dataflow resides.
            dataflow_id: The dataflow ID.
            destination_type: Target destination type - 'Lakehouse' or 'Warehouse'.
            destination_workspace_id: Workspace ID where the target Lakehouse/Warehouse resides.
            destination_item_id: The ID of the target Lakehouse or Warehouse.
            mode: Controls save behavior. One of:
                - 'preview' (default): Returns the modified definition without saving.
                - 'replace': Saves changes back to Fabric, replacing the existing dataflow.
                    CI/CD Gen2: Updates in-place. Standard Gen2: Deletes original and
                    creates a new CI/CD dataflow with the same name.
                - 'create': Creates a new CI/CD dataflow with '_cicd' suffix, keeping the
                    original dataflow untouched.
            compute_engine_settings: Compute engine settings for the CI/CD dataflow.
                Only used when mode is 'replace' or 'create' and converting from standard to CI/CD.

        Returns:
            Dict: When mode='preview', a deep copy of the definition with updated data destinations.
                When mode='replace' or 'create', the API response from updating/creating the dataflow.
                Returns error dict if the definition cannot be fetched or format is unrecognized.
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}
        if dataflow_id == '':
            return {'message': 'Missing dataflow id, please check.', 'content': ''}
        if destination_type.lower() not in ('lakehouse', 'warehouse'):
            return {'message': 'destination_type must be "Lakehouse" or "Warehouse".', 'content': ''}
        if mode not in ('preview', 'replace', 'create'):
            return {'message': "mode must be 'preview', 'replace', or 'create'.", 'content': ''}

        # Try CI/CD format first (Fabric API)
        print(f"Checking if dataflow {dataflow_id} is Gen2 CI/CD...")
        cicd_result = self.get_dataflow_gen2_definition(workspace_id, dataflow_id)
        is_cicd = cicd_result.get('message') == 'Success'

        if is_cicd:
            definition = cicd_result['content']
        else:
            # Fall back to standard format (PBI API)
            print("Dataflow is standard Gen2. Fetching definition via PBI API...")
            pbi_result = self._get_dataflow_pbi_definition(workspace_id, dataflow_id)
            if pbi_result.get('message') == 'Success':
                definition = pbi_result['content']
            else:
                return {'message': f'Failed to fetch dataflow definition. CI/CD: {cicd_result.get("message")}. PBI: {pbi_result.get("message")}', 'content': ''}

        # Change data destination
        print(f"Changing data destination to {destination_type}...")
        modified = self._change_data_destination(definition, destination_type, destination_workspace_id, destination_item_id)

        if mode == 'preview':
            return modified

        # Extract display name
        if is_cicd:
            display_name = 'dataflow'
            for part in modified.get('definition', {}).get('parts', []):
                if part['path'] == '.platform':
                    platform = json.loads(base64.b64decode(part['payload']).decode('utf-8'))
                    display_name = platform.get('metadata', {}).get('displayName', 'dataflow')
                    break
        else:
            display_name = definition.get('name', 'dataflow')

        if mode == 'replace':
            if is_cicd:
                print(f"Updating Dataflow Gen2 CI/CD '{display_name}' (ID: {dataflow_id}) in-place...")
                return self.update_dataflow_gen2_from_definition(
                    workspace_id, dataflow_id, display_name, modified
                )
            else:
                # Standard Gen2 — convert to CI/CD, delete original, create new with same name
                print("Converting to CI/CD format...")
                cicd_definition = self._convert_gen2_to_cicd_definition(modified, display_name, compute_engine_settings)

                if cicd_definition is None:
                    return {'message': {'error': 'Could not extract mashup document from dataflow.', 'content': ''}}

                print(f"Deleting original standard dataflow '{display_name}' (ID: {dataflow_id})...")
                delete_result = self.delete_dataflow(workspace_id, dataflow_id, type='pbi')
                if delete_result.get('message') != 'Success':
                    print(f"Warning: Could not delete original dataflow: {delete_result}")
                    return {'message': {'error': f'Failed to delete original dataflow before recreating: {delete_result}', 'content': ''}}

                print(f"Creating Dataflow Gen2 CI/CD '{display_name}' in workspace {workspace_id}...")
                return self.create_dataflow_gen2_from_definition(workspace_id, display_name, cicd_definition)

        elif mode == 'create':
            # Create a new dataflow with _cicd suffix, keep original untouched
            new_name = display_name + '_cicd'

            if is_cicd:
                # Update display name in .platform for the new copy
                for part in modified['definition']['parts']:
                    if part['path'] == '.platform':
                        platform = json.loads(base64.b64decode(part['payload']).decode('utf-8'))
                        platform['metadata']['displayName'] = new_name
                        part['payload'] = base64.b64encode(
                            json.dumps(platform, indent=2).encode('utf-8')
                        ).decode('utf-8')
                        break

                print(f"Creating new Dataflow Gen2 CI/CD '{new_name}' in workspace {workspace_id}...")
                return self.create_dataflow_gen2_from_definition(workspace_id, new_name, modified)
            else:
                print("Converting to CI/CD format...")
                cicd_definition = self._convert_gen2_to_cicd_definition(modified, new_name, compute_engine_settings)

                if cicd_definition is None:
                    return {'message': {'error': 'Could not extract mashup document from dataflow.', 'content': ''}}

                print(f"Creating new Dataflow Gen2 CI/CD '{new_name}' in workspace {workspace_id}...")
                return self.create_dataflow_gen2_from_definition(workspace_id, new_name, cicd_definition)


    def create_dataflow_with_new_destination(
                self,
                workspace_id: str,
                dataflow_id: str,
                destination_type: str,
                destination_workspace_id: str,
                destination_item_id: str,
                display_name: str = '',
                target_workspace_id: str = '',
                compute_engine_settings: Dict = None) -> Dict:
        """
        Creates a new Dataflow Gen2 CI/CD from an existing Gen2 dataflow (standard or CI/CD),
        changing the data destination to a new Lakehouse or Warehouse.

        Auto-detects whether the source is standard (PBI API) or CI/CD (Fabric API):
        - Standard Gen2: Fetches via PBI API, changes destination, converts to CI/CD, creates.
        - CI/CD Gen2: Fetches via Fabric API, changes destination, creates.

        Only queries with an existing data destination are affected.

        Args:
            workspace_id (str): Workspace ID where the source dataflow resides.
            dataflow_id (str): ID of the source dataflow.
            destination_type (str): Target destination type - 'Lakehouse' or 'Warehouse'.
            destination_workspace_id (str): Workspace ID where the target Lakehouse/Warehouse resides.
            destination_item_id (str): The ID of the target Lakehouse or Warehouse.
            display_name (str, optional): Display name for the new dataflow.
                If not provided, uses the original name with '_cicd' suffix.
            target_workspace_id (str, optional): Workspace where the new dataflow will be created.
                If not provided, creates in the same workspace as the source.
            compute_engine_settings (Dict, optional): Compute engine settings for the new CI/CD dataflow.
                Only used when converting from standard to CI/CD format.

        Returns:
            Dict: A dictionary containing the status ('Success' or error) and the new dataflow details.
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}
        if dataflow_id == '':
            return {'message': 'Missing dataflow id, please check.', 'content': ''}
        if destination_type.lower() not in ('lakehouse', 'warehouse'):
            return {'message': 'destination_type must be "Lakehouse" or "Warehouse".', 'content': ''}

        create_workspace_id = target_workspace_id if target_workspace_id != '' else workspace_id

        # Try Fabric API first (CI/CD format)
        print(f"Checking if dataflow {dataflow_id} is Gen2 CI/CD...")
        cicd_result = self.get_dataflow_gen2_definition(workspace_id, dataflow_id)

        if cicd_result.get('message') == 'Success':
            # CI/CD dataflow
            cicd_content = cicd_result['content']

            if display_name == '':
                # Extract name from .platform
                for part in cicd_content.get('definition', {}).get('parts', []):
                    if part['path'] == '.platform':
                        platform = json.loads(base64.b64decode(part['payload']).decode('utf-8'))
                        display_name = platform.get('metadata', {}).get('displayName', 'dataflow') + '_cicd'
                        break

            # Change data destination
            print(f"Changing data destination to {destination_type}...")
            modified = self._change_data_destination(
                cicd_content, destination_type, destination_workspace_id, destination_item_id
            )

            # Update display name in .platform
            for part in modified['definition']['parts']:
                if part['path'] == '.platform':
                    platform = json.loads(base64.b64decode(part['payload']).decode('utf-8'))
                    platform['metadata']['displayName'] = display_name
                    part['payload'] = base64.b64encode(
                        json.dumps(platform, indent=2).encode('utf-8')
                    ).decode('utf-8')
                    break

            print(f"Creating Dataflow Gen2 CI/CD '{display_name}' in workspace {create_workspace_id}...")
            return self.create_dataflow_gen2_from_definition(create_workspace_id, display_name, modified)

        # Standard Gen2 - fetch from PBI API
        print("Dataflow is standard Gen2. Fetching definition via PBI API...")
        pbi_result = self._get_dataflow_pbi_definition(workspace_id, dataflow_id)

        if pbi_result.get('message') != 'Success':
            return pbi_result

        pbi_content = pbi_result['content']

        if display_name == '':
            display_name = pbi_content.get('name', 'dataflow') + '_cicd'

        # Change data destination on the standard definition
        print(f"Changing data destination to {destination_type}...")
        modified = self._change_data_destination(
            pbi_content, destination_type, destination_workspace_id, destination_item_id
        )


        # Convert to CI/CD format
        print("Converting to CI/CD format...")
        definition = self._convert_gen2_to_cicd_definition(modified, display_name, compute_engine_settings)

        if definition is None:
            return {'message': {'error': 'Could not extract mashup document from dataflow.', 'content': ''}}

        print(f"Creating Dataflow Gen2 CI/CD '{display_name}' in workspace {create_workspace_id}...")
        return self.create_dataflow_gen2_from_definition(create_workspace_id, display_name, definition)


    def _transform_mashup_to_cicd(self, document: str, gen2_content: Dict) -> str:
        """
        Transforms a Gen2 standard M document into the CI/CD mashup.pq format.

        Key transformations:
        - Adds [StagingDefinition] header if fastCopy is enabled.
        - Adds [DataDestinations] annotations before queries that write to destinations.
        - Removes internal pipeline queries (DefaultStaging, FastCopyStaging, *_WriteToDataDestination, *_TransformForWriteToDataDestination).
        - Removes [Staging = "..."] annotations.
        - Simplifies DataDestination queries by removing NavigationTable.CreateTableOnDemand wrapper.
        """
        result = document

        # 1. Add StagingDefinition if fastCopy is enabled
        if gen2_content.get('ppdf:fastCopy', False):
            result = '[StagingDefinition = [Kind = "FastCopy"]]\n' + result

        # 2. Identify queries with data destinations (those that have _WriteToDataDestination counterparts)
        dest_queries = re.findall(r'shared\s+(\w+)_WriteToDataDestination\s*=', result)

        # 3. Remove [Staging = "..."] annotations
        result = re.sub(r'\[Staging\s*=\s*"[^"]*"\]\r?\n', '', result)

        # 4. Remove internal pipeline queries
        internal_queries = ['DefaultStaging', 'FastCopyStaging']
        for qname in dest_queries:
            internal_queries.append(f'{qname}_WriteToDataDestination')
            internal_queries.append(f'{qname}_TransformForWriteToDataDestination')

        for query_name in internal_queries:
            pattern = rf'shared\s+{re.escape(query_name)}\s*=\s*let[\s\S]*?;\r?\n'
            result = re.sub(pattern, '', result)

        # 5. Add [DataDestinations] annotation before queries that have destinations
        for query_name in dest_queries:
            if re.search(
                rf'\[(?:DataDestinations|BindToDefaultDestination)\s*='
                rf'[^\n]*\]\r?\n\s*shared\s+{re.escape(query_name)}\s*=',
                result,
            ):
                continue

            writer_match = re.search(
                rf'shared\s+{re.escape(query_name)}_WriteToDataDestination\s*='
                rf'\s*let\b([\s\S]*?);\r?\n',
                document,
            )
            writer = writer_match.group(1) if writer_match else ''
            actions = set(re.findall(r'TableAction\.(\w+)', writer))
            if (f'Target = {query_name}_DataDestination' not in writer or
                    'InsertRows' not in actions or
                    actions - {'DeleteRows', 'InsertRows'}):
                raise ValueError(f'Cannot determine write method for {query_name}.')
            update_method = 'Replace' if 'TableAction.DeleteRows' in writer else 'Append'

            dest_match = re.search(
                rf'shared\s+{re.escape(query_name)}_DataDestination\s*='
                rf'\s*let\b([\s\S]*?);\r?\n',
                document,
            )
            dest_body = dest_match.group(1) if dest_match else ''
            is_warehouse = 'Fabric.Warehouse' in dest_body
            is_lakehouse = 'Lakehouse.Contents' in dest_body
            if not (is_warehouse or is_lakehouse):
                raise ValueError(f'Cannot identify data destination for {query_name}.')

            if is_lakehouse and update_method == 'Replace':
                dd_annotation = (
                    f'[DataDestinations = {{[Definition = [Kind = "Reference", '
                    f'QueryName = "{query_name}_DataDestination", IsNewTarget = true], '
                    f'Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}}]\n'
                )
            else:
                transform_match = re.search(
                    rf'shared\s+{re.escape(query_name)}_TransformForWriteToDataDestination'
                    rf'\s*=\s*let\b([\s\S]*?);\r?\n',
                    document,
                )
                transform = transform_match.group(1) if transform_match else ''
                columns_match = re.fullmatch(
                    rf'\s*SourceTable\s*=\s*Table\.SelectColumns\('
                    rf'\s*{re.escape(query_name)}\s*,\s*\{{([^}}]*)\}}\s*\)'
                    rf'\s*in\s*SourceTable\s*',
                    transform,
                )
                column_list = columns_match.group(1) if columns_match else ''
                if not re.fullmatch(
                    r'\s*"(?:[^"]|"")*"(?:\s*,\s*"(?:[^"]|"")*")*\s*',
                    column_list,
                ):
                    raise ValueError(f'Cannot preserve column mapping for {query_name}.')
                columns = (
                    [column.replace('""', '"') for column in
                     re.findall(r'"((?:[^"]|"")*)"', column_list)]
                    if columns_match else []
                )
                if not columns:
                    raise ValueError(f'Cannot preserve column mapping for {query_name}.')
                dd_annotation = self._build_warehouse_annotation(
                    query_name, columns, update_method
                ) + '\n'
            result = result.replace(f'shared {query_name} =', f'{dd_annotation}shared {query_name} =')

        # 6. Simplify DataDestination queries - remove NavigationTable.CreateTableOnDemand wrapper
        result = re.sub(
            r',\r?\n\s*Table\s*=\s*NavigationTable\.CreateTableOnDemand\([^\n]*\)\r?\nin\r?\n\s*Table;',
            '\r\nin\r\n  TableNavigation;\r\n',
            result
        )

        return result


    def _build_query_metadata(self, gen2_content: Dict, compute_engine_settings: Dict = None) -> Dict:
        """
        Builds the queryMetadata.json content for CI/CD from Gen2 standard PBI API response.

        Args:
            gen2_content (Dict): Full response from PBI API.
            compute_engine_settings (Dict, optional): Override compute engine settings.
                If not provided, derives allowFastCopy from ppdf:fastCopy.
        """
        mashup = gen2_content.get('pbi:mashup', {})
        queries_metadata = mashup.get('queriesMetadata', {})
        annotations = gen2_content.get('annotations', [])

        # Internal queries to exclude
        internal_suffixes = ('_WriteToDataDestination', '_TransformForWriteToDataDestination')
        internal_names = ('DefaultStaging', 'FastCopyStaging')

        # Filter and transform queriesMetadata
        cicd_queries = {}
        for name, meta in queries_metadata.items():
            if name in internal_names or any(name.endswith(s) for s in internal_suffixes):
                continue
            entry = {
                'queryId': meta.get('queryId', ''),
                'queryName': meta.get('queryName', name),
                'loadEnabled': bool(meta.get('loadEnabled', False))
            }
            if meta.get('queryGroupId'):
                entry['queryGroupId'] = meta['queryGroupId']
            if name.endswith('_DataDestination'):
                entry['isHidden'] = True
            cicd_queries[name] = entry

        # Extract query groups from annotations
        query_groups = []
        for ann in annotations:
            if ann.get('name') == 'pbi:QueryGroups':
                raw_groups = json.loads(ann['value'])
                for g in raw_groups:
                    group = {
                        'id': g['Id'],
                        'name': g['Name'],
                        'description': g.get('Description', '')
                    }
                    if g.get('Order') is not None:
                        group['order'] = g['Order']
                    query_groups.append(group)
                break

        # Build connections from connectionOverrides
        connections = []
        for conn in mashup.get('connectionOverrides', []):
            connections.append({
                'path': conn['path'],
                'kind': conn['kind']
            })

        # Build computeEngineSettings
        # Note: "Allow combining data from multiple sources" (pbi:mashup.fastCombine) is not
        # part of the CI/CD definition format. It must be configured via the Fabric portal UI.
        if compute_engine_settings is not None:
            engine_settings = compute_engine_settings
        else:
            engine_settings = {}
            fast_copy = gen2_content.get('ppdf:fastCopy', False)
            if not fast_copy:
                engine_settings['allowFastCopy'] = False

        return {
            'formatVersion': '202502',
            'computeEngineSettings': engine_settings,
            'name': gen2_content.get('name', ''),
            'queryGroups': query_groups,
            'documentLocale': gen2_content.get('culture', 'en-US'),
            'queriesMetadata': cicd_queries,
            'connections': connections
        }


    def _get_dataflow_pbi_datasources(
        self, workspace_id: str, dataflow_id: str, headers: Optional[Dict] = None
    ) -> Dict:
        """Return the data sources bound to a standard Power BI dataflow."""
        url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}/datasources'
        response = self._request_with_retry(
            'GET', url, headers=headers if headers is not None else self.headers
        )
        if response.status_code != 200:
            return {'message': {'error': response.text, 'status_code': response.status_code}}
        return {'message': 'Success', 'content': response.json().get('value', [])}


    def _get_accessible_fabric_connections(self) -> Dict:
        """List every Fabric connection visible to the current principal."""
        url = f'{self.fabric_api_base_url}/v1/connections'
        connections = []
        while url:
            response = self._request_with_retry('GET', url, headers=self.headers, timeout=60)
            if response.status_code != 200:
                return {'message': {'error': response.text,
                                    'status_code': response.status_code}}
            page = response.json()
            connections.extend(page.get('value', []))
            url = page.get('continuationUri', '')
            if url and not url.startswith(f'{self.fabric_api_base_url}/v1/connections'):
                return {'message': {'error': 'Invalid connections continuation URL.'}}
        return {'message': 'Success', 'content': connections}


    @staticmethod
    def _bind_accessible_connection_ids(
        definition: Dict, source_document: str, connections: List[Dict]
    ) -> None:
        """Bind exact source and destination paths to visible shared connections.

        Standard Gen2 exports can contain stale connection overrides and IDs
        for personal connections. Resolve literal M connector paths instead.
        Unsupported or ambiguous paths fail before item creation.
        """
        m_string = r'"((?:[^"]|"")*)"'
        sql_pattern = re.compile(
            r'Sql\.Database\s*\(\s*' + m_string + r'\s*,\s*' +
            m_string + r'\s*(?=[,)])',
            re.I,
        )
        sql_calls = re.findall(r'\bSql\.Database\s*\(', source_document, re.I)
        sql_matches = list(sql_pattern.finditer(source_document))
        if len(sql_calls) != len(sql_matches):
            raise ValueError('Cannot resolve a dynamic SQL connection path.')

        required = set()
        for match in sql_matches:
            server = match.group(1).replace('""', '"')
            database = match.group(2).replace('""', '"')
            required.add(('SQL', f'{server};{database}'))
        if re.search(r'\bFabric\.Warehouse\s*\(', source_document, re.I):
            required.add(('Warehouse', 'Warehouse'))
        if re.search(r'\bLakehouse\.Contents\s*\(', source_document, re.I):
            required.add(('Lakehouse', 'Lakehouse'))

        metadata_part = next(
            part for part in definition['definition']['parts']
            if part['path'] == 'queryMetadata.json'
        )
        metadata = json.loads(base64.b64decode(metadata_part['payload']))
        known_kinds = {'sql', 'warehouse', 'lakehouse'}
        unsupported = {
            item.get('kind', '') for item in metadata.get('connections', [])
            if item.get('kind', '').casefold() not in known_kinds
        }
        if unsupported:
            raise ValueError(f'Unsupported connection kinds: {sorted(unsupported)}.')
        if not required:
            raise ValueError('No supported source or destination connections found.')

        bound = []
        shareable_types = {'ShareableCloud', 'OnPremisesGateway',
                           'VirtualNetworkGateway'}
        for kind, path in sorted(required):
            matches = [item for item in connections
                       if item.get('connectivityType') in shareable_types and
                       (item.get('connectionDetails') or {}).get('type', '').casefold() == kind.casefold() and
                       (item.get('connectionDetails') or {}).get('path') == path]
            if len(matches) != 1 or not matches[0].get('id') or not matches[0].get('gatewayId'):
                raise ValueError(
                    f'Expected one accessible {kind} connection for {path}; '
                    f'found {len(matches)}.'
                )
            match = matches[0]
            bound.append({
                'kind': kind,
                'path': path,
                'connectionId': json.dumps({
                    'ClusterId': match['gatewayId'],
                    'DatasourceId': match['id'],
                }, separators=(',', ':')),
            })

        metadata['connections'] = bound
        metadata_part['payload'] = base64.b64encode(
            json.dumps(metadata, indent=2).encode('utf-8')
        ).decode('utf-8')


    @staticmethod
    def _bind_dataflow_connection_ids(definition: Dict, datasources: List[Dict]) -> None:
        """Bind source data-source IDs to exact CI/CD connection paths.

        The source export can contain unused connection overrides. Only paths
        reported by the bound data-source API are retained. Ambiguous or
        unmatchable data sources fail before the new item is created.
        """
        part = next(
            item for item in definition['definition']['parts']
            if item['path'] == 'queryMetadata.json'
        )
        metadata = json.loads(base64.b64decode(part['payload']))
        connections = metadata.get('connections', [])
        bound = []
        for source in datasources:
            details = source.get('connectionDetails') or {}
            source_type = source.get('datasourceType', '').casefold()
            if source_type == 'sql':
                server = details.get('server', '')
                database = details.get('database', '')
                kind, path = 'sql', f'{server};{database}' if database else server
            elif source_type == 'extension':
                kind = str(details.get('extensionDataSourceKind', '')).casefold()
                path = details.get('extensionDataSourcePath', '')
            else:
                kind = source_type
                path = details.get('path', '')

            matches = [entry for entry in connections
                       if entry.get('kind', '').casefold() == kind and
                       entry.get('path') == path]
            if (not kind or not path or len(matches) != 1 or
                    not source.get('gatewayId') or not source.get('datasourceId') or
                    matches[0] in bound):
                raise ValueError(
                    f'Cannot identify a unique connection for source data source '
                    f'{source.get("datasourceId", "unknown")}.')
            entry = matches[0]
            entry['connectionId'] = json.dumps({
                'ClusterId': source['gatewayId'],
                'DatasourceId': source['datasourceId'],
            }, separators=(',', ':'))
            bound.append(entry)

        if connections and not bound:
            raise ValueError('Source dataflow connections cannot be verified.')
        metadata['connections'] = bound
        part['payload'] = base64.b64encode(
            json.dumps(metadata, indent=2).encode('utf-8')
        ).decode('utf-8')


    def _convert_gen2_to_cicd_definition(self, gen2_content: Dict, display_name: str, compute_engine_settings: Dict = None) -> Dict:
        """
        Converts a Gen2 standard dataflow definition (from PBI API) to Gen2 CI/CD definition format (Fabric API).

        Builds three definition parts:
        - mashup.pq: Transformed Power Query M script.
        - queryMetadata.json: Query metadata, groups, connections.
        - .platform: Platform metadata with display name.

        Args:
            gen2_content (Dict): Full response from PBI API GET /groups/{ws}/dataflows/{df}.
            display_name (str): Display name for the new CI/CD dataflow.
            compute_engine_settings (Dict, optional): Override compute engine settings
                (e.g. allowFastCopy, allowPartitionedCompute, allowModernEvaluationEngine).
                If not provided, derives from source properties.

        Returns:
            Dict: CI/CD definition payload ready for create_dataflow_gen2_from_definition, or None if conversion fails.
        """
        mashup = gen2_content.get('pbi:mashup', {})
        document = mashup.get('document', '')

        if not document:
            return None

        # Build mashup.pq
        mashup_pq = self._transform_mashup_to_cicd(document, gen2_content)

        # Build queryMetadata.json
        query_metadata = self._build_query_metadata(gen2_content, compute_engine_settings)

        # Build .platform
        platform = {
            "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
            "metadata": {
                "type": "Dataflow",
                "displayName": display_name
            },
            "config": {
                "version": "2.0",
                "logicalId": "00000000-0000-0000-0000-000000000000"
            }
        }

        # Encode all parts as base64
        mashup_pq_b64 = base64.b64encode(mashup_pq.encode('utf-8')).decode('utf-8')
        query_metadata_b64 = base64.b64encode(json.dumps(query_metadata, indent=2).encode('utf-8')).decode('utf-8')
        platform_b64 = base64.b64encode(json.dumps(platform, indent=2).encode('utf-8')).decode('utf-8')

        return {
            "definition": {
                "parts": [
                    {"path": "queryMetadata.json", "payload": query_metadata_b64, "payloadType": "InlineBase64"},
                    {"path": "mashup.pq", "payload": mashup_pq_b64, "payloadType": "InlineBase64"},
                    {"path": ".platform", "payload": platform_b64, "payloadType": "InlineBase64"}
                ]
            }
        }


    def _refresh_upgraded_dataflow(
        self, result: Dict, workspace_id: str, refresh_access_token: str = ''
    ) -> Dict:
        """Refresh a newly created CI/CD dataflow and wait for its terminal state."""
        if result.get('message') != 'Success':
            return result

        content = result.get('content') or {}
        item_id = content.get('id') or content.get('artifactMetadata', {}).get('objectId')
        if not item_id:
            return {
                'message': {'error': 'Created dataflow response has no item ID for refresh.'},
                'content': content,
            }

        headers = (dict(self.headers, Authorization=f'Bearer {refresh_access_token}')
                   if refresh_access_token else self.headers)
        url = (f'{self.fabric_api_base_url}/v1/workspaces/{workspace_id}'
               f'/items/{item_id}/jobs/Refresh/instances')
        response = self._request_with_retry(
            'POST', url, headers=headers,
            json={'executionData': {'executeOption': 'ApplyChangesIfNeeded'}},
            timeout=60,
        )
        if response.status_code != 202:
            return {
                'message': {'error': f'Refresh request failed: {response.text}',
                            'status_code': response.status_code},
                'content': content,
            }

        job_url = response.headers.get('Location', '')
        if not job_url:
            return {
                'message': {'error': 'Refresh accepted without a job location.'},
                'content': content,
            }

        deadline = time.monotonic() + 3600
        while True:
            if time.monotonic() >= deadline:
                return {
                    'message': {'error': 'Timed out waiting for dataflow refresh.'},
                    'content': content,
                    'refresh': {'status': 'InProgress', 'location': job_url},
                }
            delay = response.headers.get('Retry-After', '5')
            try:
                delay = max(float(delay), 0)
            except (TypeError, ValueError):
                delay = 5
            time.sleep(min(delay, max(deadline - time.monotonic(), 0)))
            response = self._request_with_retry(
                'GET', job_url, headers=headers, timeout=60,
            )
            if response.status_code != 200:
                return {
                    'message': {'error': f'Could not check refresh: {response.text}',
                                'status_code': response.status_code},
                    'content': content,
                    'refresh': {'location': job_url},
                }
            job = response.json()
            status = job.get('status', '')
            if status == 'Completed':
                result['refresh'] = job
                return result
            if status in ('Failed', 'Cancelled', 'Deduped'):
                return {
                    'message': {'error': f'Dataflow refresh {status.lower()}.'},
                    'content': content,
                    'refresh': job,
                }


    def upgrade_to_gen2_cicd(
                self,
                workspace_id: str,
                dataflow_id: str,
                display_name: str = '',
                description: str = '',
                destination_workspace_id: str = '',
                include_schedule: bool = False,
                compute_engine_settings: Dict = None,
                source_type: str = 'gen1',
                refresh: bool = False,
                use_accessible_connections: bool = False,
                refresh_access_token: str = '',
                pbi_access_token: str = '') -> Dict:
        """
        Upgrades a Dataflow Gen1 or Gen2 (standard) to Dataflow Gen2 CI/CD (native Fabric).

        For Gen1: Uses the Power BI saveAsNativeArtifact API (preview) to convert directly.
        Handles connection format updates, sensitivity labels, and optionally migrates refresh schedules.

        For Gen2 (standard): Fetches the definition via PBI API and converts it to the CI/CD format
        (mashup.pq, queryMetadata.json, .platform), then creates a new Dataflow Gen2 CI/CD via Fabric API.
        Preserves each configured destination and verifies its workspace, item, and schema
        before creating the new item. Fails closed when preservation cannot be verified.
        Reuses bound source connection IDs by default, or resolves exact shared
        connection paths visible to the client when requested.
        Credentials remain in the connection service and are not copied.
        If the dataflow is already CI/CD, it re-creates it with the given display name.

        Gen1 stores data internally and has no Gen2 data destination to reuse.

        Note: This method creates a NEW Dataflow Gen2 CI/CD item. The original dataflow is NOT
        deleted automatically. You can use delete_dataflow() to remove the original after verifying
        the new dataflow works correctly.

        Args:
            workspace_id (str): The ID of the workspace where the source dataflow resides.
            dataflow_id (str): The ID of the source dataflow to upgrade.
            display_name (str, optional): The display name for the new Dataflow Gen2 CI/CD.
                If not provided, for Gen1 the API auto-generates a name (e.g. original_name_copy1).
                For Gen2, uses the original dataflow name with '_cicd' suffix.
            description (str, optional): Description for the new artifact. If not provided,
                copies the description from the source dataflow (Gen1 only).
            destination_workspace_id (str, optional): The ID of the workspace where the new dataflow
                will be created. If not provided, creates in the same workspace as the source.
            include_schedule (bool, optional): Whether to migrate the refresh schedule from the source
                dataflow (Gen1 only). The schedule is copied in disabled state. Defaults to False.
            compute_engine_settings (Dict, optional): Compute engine settings for the new CI/CD dataflow
                (Gen2 only). Supported keys: allowFastCopy (bool), allowPartitionedCompute (bool),
                allowModernEvaluationEngine (bool). If not provided, derives allowFastCopy from the
                source dataflow's ppdf:fastCopy setting.
            source_type (str): Type of source dataflow - 'gen1' or 'gen2'. Defaults to 'gen1'.
            refresh (bool): When True, refresh the new dataflow and wait for completion.
                Defaults to False.
            use_accessible_connections (bool): For a standard Gen2 source, bind
                exact connector paths to shared connections visible to this client
                instead of copying the source dataflow's connection IDs.
                Defaults to False.
            refresh_access_token (str): Optional delegated Fabric user token for
                the refresh job. Useful when the client uses a service principal,
                which Fabric does not allow to refresh Dataflow Gen2 CI/CD.
                The token is used only to start and poll the refresh job.
            pbi_access_token (str): Optional Power BI audience token for reading
                the standard source definition and bound data sources. Use it
                when this client's primary token is for the Fabric audience.

        Returns:
            Dict: A dictionary containing the status ('Success' or error) and the details of the newly created Dataflow Gen2 CI/CD.
        """
        if workspace_id == '':
            return {'message': 'Missing workspace id, please check.', 'content': ''}

        if dataflow_id == '':
            return {'message': 'Missing dataflow id, please check.', 'content': ''}

        if source_type not in ('gen1', 'gen2'):
            return {'message': 'source_type must be "gen1" or "gen2".', 'content': ''}

        if use_accessible_connections and source_type != 'gen2':
            return {'message': 'use_accessible_connections requires source_type="gen2".'}

        # If no destination workspace provided, use the source workspace
        target_workspace_id = destination_workspace_id if destination_workspace_id != '' else workspace_id
        pbi_headers = (dict(self.headers, Authorization=f'Bearer {pbi_access_token}')
                       if pbi_access_token else self.headers)

        if source_type == 'gen1':
            # Use the dedicated saveAsNativeArtifact API for Gen1 → Gen2 CI/CD conversion
            request_url = f'{self.main_url}/groups/{workspace_id}/dataflows/{dataflow_id}/saveAsNativeArtifact'

            body = {
                'includeSchedule': include_schedule
            }

            if display_name != '':
                body['displayName'] = display_name

            if description != '':
                body['description'] = description

            if target_workspace_id != workspace_id:
                body['targetWorkspaceId'] = target_workspace_id

            print(f"Converting Gen1 dataflow {dataflow_id} to Gen2 CI/CD via saveAsNativeArtifact...")
            r = requests.post(url=request_url, headers=pbi_headers, json=body)

            if r.status_code == 200:
                response = json.loads(r.content)
                artifact = response.get('artifactMetadata', {})
                errors = response.get('errors', [])

                if errors:
                    print(f"Migration completed with warnings: {errors}")

                print(f"Successfully created Gen2 CI/CD. New artifact ID: {artifact.get('objectId', 'N/A')}")
                result = {'message': 'Success', 'content': response, 'warnings': errors}
                return self._refresh_upgraded_dataflow(
                    result, target_workspace_id, refresh_access_token
                ) if refresh else result
            else:
                try:
                    response = json.loads(r.content)
                    error_message = response.get('error', {}).get('message', r.text)
                except Exception:
                    error_message = r.text
                print(f"Error converting Gen1 dataflow: {r.status_code} - {error_message}")
                return {'message': {'error': error_message, 'status_code': r.status_code}}

        elif source_type == 'gen2':
            # For Gen2: first check if already CI/CD via Fabric API
            print(f"Checking if dataflow {dataflow_id} is already Gen2 CI/CD...")
            gen2_definition = self.get_dataflow_gen2_definition(workspace_id, dataflow_id)

            if gen2_definition.get('message') == 'Success':
                if use_accessible_connections:
                    return {'message': 'use_accessible_connections requires a standard Gen2 source.'}
                # Already a CI/CD dataflow - re-create with the definition
                if display_name == '':
                    display_name = gen2_definition['content'].get('displayName', 'dataflow') + '_cicd'

                print(f"Dataflow is already Gen2 CI/CD. Creating copy as '{display_name}' in workspace {target_workspace_id}...")
                result = self.create_dataflow_gen2_from_definition(target_workspace_id, display_name, gen2_definition['content'])
                return self._refresh_upgraded_dataflow(
                    result, target_workspace_id, refresh_access_token
                ) if refresh else result

            # Standard Gen2 - fetch from PBI API and convert
            print("Dataflow is standard Gen2. Fetching definition via PBI API for conversion...")
            pbi_result = self._get_dataflow_pbi_definition(
                workspace_id, dataflow_id, headers=pbi_headers
            )

            if pbi_result.get('message') != 'Success':
                return pbi_result

            pbi_content = pbi_result['content']

            # If display_name not provided, use original name with _cicd suffix
            if display_name == '':
                display_name = pbi_content.get('name', 'dataflow') + '_cicd'

            # Convert PBI API definition to CI/CD format. Do not create a dataflow
            # when its destination cannot be carried into the new definition.
            try:
                definition = self._convert_gen2_to_cicd_definition(
                    pbi_content, display_name, compute_engine_settings
                )
            except ValueError as exc:
                return {'message': {'error': str(exc)}, 'content': ''}

            if definition is None:
                return {'message': {'error': 'Could not extract mashup document from dataflow. The dataflow may not contain any queries.', 'content': ''}}

            source_destinations = self._get_data_destinations_standard(pbi_content)
            new_destinations = self._get_data_destinations_cicd(definition)
            if (source_destinations.get('message') != 'Success' or
                    new_destinations.get('message') != 'Success'):
                return {'message': {'error': 'Could not verify data destination preservation.'}, 'content': ''}

            document = pbi_content.get('pbi:mashup', {}).get('document', '')
            source_tables = source_destinations['content']
            new_tables = new_destinations['content']
            declared_writers = len(re.findall(
                r'shared\s+(?:#"[^"]+_WriteToDataDestination"|'
                r'\w+_WriteToDataDestination)\s*=', document
            ))
            declared_default_binds = len(re.findall(
                r'\[BindToDefaultDestination\s*=\s*true\]', document, re.I
            ))
            if (declared_writers + declared_default_binds > len(source_tables) or
                    (('_DataDestination' in document or
                      'DefaultDestination' in document) and not source_tables) or
                    any(not row['workspace_id'] or not row['item_id'] for row in source_tables)):
                return {'message': {'error': 'Source data destination cannot be verified.'}, 'content': ''}

            def destination_identity(row):
                return (
                    row['name'], row['destination_type'], row['workspace_id'],
                    row['item_id'], row['sql_schema'],
                )

            if sorted(map(destination_identity, source_tables)) != sorted(
                map(destination_identity, new_tables)
            ):
                return {'message': {'error': 'Converted data destination differs from the source.'}, 'content': ''}

            # Connection credentials stay in the service. Reuse only the
            # source's bound connection IDs, never credential material.
            if use_accessible_connections:
                accessible_result = self._get_accessible_fabric_connections()
                if accessible_result.get('message') != 'Success':
                    return accessible_result
                try:
                    self._bind_accessible_connection_ids(
                        definition, document, accessible_result['content']
                    )
                except ValueError as exc:
                    return {'message': {'error': str(exc)}, 'content': ''}
            elif pbi_content.get('pbi:mashup', {}).get('connectionOverrides'):
                datasource_result = self._get_dataflow_pbi_datasources(
                    workspace_id, dataflow_id, headers=pbi_headers
                )
                if datasource_result.get('message') != 'Success':
                    return datasource_result
                try:
                    self._bind_dataflow_connection_ids(
                        definition, datasource_result['content']
                    )
                except ValueError as exc:
                    return {'message': {'error': str(exc)}, 'content': ''}

            # Create the new Gen2 CI/CD dataflow
            print(f"Creating Dataflow Gen2 CI/CD '{display_name}' in workspace {target_workspace_id}...")
            result = self.create_dataflow_gen2_from_definition(target_workspace_id, display_name, definition)
            return self._refresh_upgraded_dataflow(
                result, target_workspace_id, refresh_access_token
            ) if refresh else result

