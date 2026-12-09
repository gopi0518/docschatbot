# RAG revision consistency with etcd

This walkthrough follows revision 3 of `report-42` through upload, indexing, activation, and retrieval. Revision 2 starts active. All payloads and states below are illustrative.

- **H** is the highest accepted source revision.
- **A** is the active revision.
- A chunk is eligible when its revision equals **A and H**, the revision is available, the chunk matches the manifest, and the caller has access.

## Change map

| Step | File or component | Change |
| --- | --- | --- |
| [1. Prepare upload](#1-prepare-upload) | `genaidocsexplorer.py` | Call `publish_document_revision()` once after splitting the PDF. Build the manifest and deterministic chunk IDs. |
| [2. Publish events](#2-publish-events) | `genaidocsexplorer.py` | Publish the revision declaration and chunk events to Kafka, keyed by document ID. |
| [3. Accept revision](#3-accept-revision) | Index worker and proposed `revision_ledger.py` | Persist the verified manifest and advance H with compare-and-set. |
| [4. Index chunks](#4-index-chunks) | Index worker and Elasticsearch | Write immutable chunks and verify visibility through the serving search path. |
| [5. Activate revision](#5-activate-revision) | Index worker and proposed `revision_ledger.py` | Set A only when all chunks are search-visible and H still matches the revision. |
| [6. Retrieve candidates](#6-retrieve-candidates) | `asyngenaichat.py` | Retrieve ranked Elasticsearch candidates. |
| [7. Validate candidates](#7-validate-candidates) | `asyngenaichat.py` and proposed `revision_ledger.py` | Check a linearizable etcd read, manifest membership, availability, and access before generation. |
| [8. Generate or abstain](#8-generate-or-abstain) | `asyngenaichat.py` | Call the LLM with eligible evidence or return a status when evidence is insufficient. |
| [9. Deliver the response](#9-deliver-the-response) | `ccloud_lib.py` and `asyngenaichatres.py` | Carry the status through the response schema and Socket.IO. |

The proposed upload code sends JSON to `source_docs_v2`. Configure the consumer to decode JSON. Keep Kafka settings in `client.properties` and load etcd connection settings separately. The worker that writes to `doc_embeddings_elastic_v2` is the integration point for steps 3–5.

## 1. Prepare upload

Internal manifest summary after splitting the PDF:

```json
{"doc_id":"report-42","source_revision":3,"expected_chunk_ids":["c1","c2","c3"]}
```

The actual manifest also includes content hashes and the embedding model version. Chunk IDs are shortened here for readability.

## 2. Publish events

Kafka event sequence, all keyed by `report-42`:

```json
[
  {"event_type":"revision_declared","source_revision":3},
  {"event_type":"chunk","source_revision":3,"chunk_id":"c1"},
  {"event_type":"chunk","source_revision":3,"chunk_id":"c2"},
  {"event_type":"chunk","source_revision":3,"chunk_id":"c3"}
]
```

HTTP 202 after Kafka acknowledges all events:

```json
{"doc_id":"report-42","source_revision":3,"status":"queued"}
```

## 3. Accept revision

Ledger state after the worker verifies and persists the manifest and advances H:

```json
{"doc_id":"report-42","H":3,"A":2}
```

## 4. Index chunks

Worker observation while indexing is incomplete:

```json
{"source_revision":3,"search_visible":["c1","c2"],"missing":["c3"],"H":3,"A":2}
```

## 5. Activate revision

Ledger state after all expected chunks are search-visible and the activation transaction succeeds:

```json
{"doc_id":"report-42","H":3,"A":3}
```

## 6. Retrieve candidates

Elasticsearch may return candidates from both revisions:

```json
[
  {"doc_id":"report-42","source_revision":2,"chunk_id":"c4"},
  {"doc_id":"report-42","source_revision":3,"chunk_id":"c1"}
]
```

## 7. Validate candidates

While revision 3 is still indexing:

```json
{"H":3,"A":2,"eligible_chunk_ids":[]}
```

After activation, assuming manifest and access checks pass:

```json
{"H":3,"A":3,"eligible_chunk_ids":["c1"]}
```

## 8. Generate or abstain

If eligible evidence is sufficient:

```json
{"status":"answered","answer":"Revenue was $115M."}
```

If the required revision is still indexing after a bounded refill:

```json
{"status":"evidence_pending","answer":null}
```

If the ledger is unavailable and the required evidence cannot be validated:

```json
{"status":"validation_unavailable","answer":null}
```

## 9. Deliver the response

Example Socket.IO payload while evidence is pending:

```json
{"reqid":"q-101","status":"evidence_pending","answer":null}
```

## End-to-end check

1. Start with revision 2 active. Upload revision 3 and pause indexing before `c3` becomes search-visible.
2. Query for an answer that depends on this document. Confirm H is 3, A is 2, and zero chunks from the document reach the LLM.
3. Resume indexing and confirm all revision 3 chunks become search-visible and A advances to 3.
4. Repeat the query and verify that only eligible revision 3 chunks from the document reach the LLM.
