# Contract: Local Memory HTTP Management

See the [MemoryService management API reference](../../../docs/memory-service-api.md) for the implemented desktop routes, request fields, response schemas, and error codes.

## Host and data boundaries

- Management shares the profile's owner-bound MemoryService with the command surface. The listener is desktop-only and opt-in, with a private Unix socket and a bearer credential from a private file. Android embedded and independent ACP workers do not open this listener. No TCP listener or browser/CORS access in v1. See [operations](operations.md) for configuration and profile recovery.
- The caller cannot select an owner or submit an arbitrary `ChangeSet`. Versioned mutations go through service validation and commit atomically. Archive preserves history; forget purges managed content and fences off related evidence. Detail responses expose provenance references, not raw session transcripts. Do not log credentials, query text, memory content or sensitive values.
- On App shutdown, reject new requests and drain admitted handlers before the plugin closes its stores. On grace timeout, cancel outstanding request contexts. A mutation commits fully or cancels without partial writes; a lost response does not tell the client which happened.
