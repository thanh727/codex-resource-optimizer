# CRO development

Follow the [Resource Optimization Only ADR](plugins/cro/docs/ADR-CRO-Resource-Optimization-Only.md).

- Use bounded retrieval when it preserves the evidence a task needs.
- Preserve native host authorization and independent review.
- Run the offline verification suite for release changes.
- Use synthetic test inputs. Keep raw session data, private application integrations and credentials out of this repository.
