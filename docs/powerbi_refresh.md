# Power BI refresh lifecycle (draft)

The shared conflict resolver lives in msdev-kit, not the consuming orchestrator. Initial scope is Dataflow Gen1 and standard semantic-model refresh. Existing Dataset.refresh calls remain unchanged unless an explicit on_already_running policy is supplied. Dataflow.refresh defaults to fail.

```python
from msdev_kit import Auth
from msdev_kit.fabric import Dataset, Dataflow

auth = Auth(tenant_id='...', client_id='...', client_secret='...')
dataset = Dataset(auth.get_token('pbi'))
dataflow = Dataflow(auth.get_token('pbi'))

# Illustrative only: these calls mutate remote resources.
# dataset.refresh('workspace-id', 'dataset-id', on_already_running='restart')
# dataflow.refresh('workspace-id', 'dataflow-id', on_already_running='wait')
```

Policies: fail rejects an active refresh; wait waits for its terminal state before submitting a new refresh; restart requests cancellation and waits for terminal status before submitting; reuse accepts an existing refresh only after it succeeds. Cancellation failure never silently becomes wait. History and cancellation methods are available independently. A returned Accepted result is submission acceptance, not completion. The timeout currently bounds conflict polling, not an in-flight HTTP request. Existing HTTP helper retries explicit 429 responses, not ambiguous transport errors.

## Remaining work before release

- Implement shared monitoring of the newly submitted job, including safe Gen1 transaction correlation where POST does not return a transaction ID.
- Support nonblocking/resumable conflict handling suitable for n8n Wait nodes and FastAPI.
- Add enhanced refresh request body support, token renewal, bounded request deadlines, and complete mocked endpoint/timeout/retry coverage.
- Confirm status vocabulary and cancellation behavior in approved nonproduction environments, including service-principal and Pro capacity combinations.
- Validate concurrency with caller-provided distributed artifact locks. The current preflight check is not an atomic lock.
- Update public README and examples, run the full suite and build before marking ready.

References: [Gen1 refresh](https://learn.microsoft.com/en-us/rest/api/power-bi/dataflows/refresh-dataflow), [Gen1 transactions](https://learn.microsoft.com/en-us/rest/api/power-bi/dataflows/get-dataflow-transactions), [Gen1 cancellation](https://learn.microsoft.com/en-us/rest/api/power-bi/dataflows/cancel-dataflow-transaction), [Dataset cancellation](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/cancel-refresh-in-group), [Dataset history](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/get-refresh-history-in-group).
