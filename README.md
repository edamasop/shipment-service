# shipment-service

Owns shipment lookup and delivery state changes. A shipment is created after a
successful payment; an admin advances it through `SHIPPING` to `DELIVERED`.

## HTTP API

The OpenAPI contract for this service is [`openapi/openapi.yaml`](openapi/openapi.yaml).

| Method | Path | Access |
|---|---|---|
| `GET` | `/v1/shipments/order/{orderID}` | Order owner or admin |
| `GET` | `/v1/shipments/{id}` | Shipment owner or admin |
| `PATCH` | `/v1/shipments/{id}` | Admin |

`/health`, `/ready`, and `/metrics` are also available without a token.
