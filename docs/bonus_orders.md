# Triton `bonus_orders` crawl

The Postman collection does not include a saved example response for `GET /api/partner/crawler/bonus_orders`. The processor ([`src/ingestion/processors/bonus_orders.py`](../src/ingestion/processors/bonus_orders.py)) accepts flexible keys aligned with other crawler rows:

- **order identity:** `order_number`, `id`, `order_id`, or `ref_id`
- **account:** `account` or `player_account`
- **player id:** `member_id` or `player_id` (if absent, a stable synthetic id is derived from the account string)
- **amount / fee / status:** `amount`, `fee`, `status` or `order_status`
- **times:** `created_at`, `source_created_at`, `transaction_at`

**Action:** After connecting to the real Triton environment, capture one JSON response (redact PII) and append a sample `records[0]` object below so field mappings can be tightened.

```json
{
  "_instruction": "Paste a sample bonus_orders record here after live verification."
}
```

The separate **`/api/partner/crawler/bonus`** route returns promotion **catalog** rows and is ingested into `core.triton_bonus_catalog` (see Postman example with `id`, `bonus_code`, `min_deposit`, etc.).
