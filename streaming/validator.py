from pydantic import ValidationError
from schemas import Order, OrderItem, Review

SCHEMAS = {
    "orders": Order,
    "order_items": OrderItem,
    "reviews": Review
}


def validate_record(dataset, record):

    record = {
        key.lower(): value
        for key, value in record.items()
    }

    try:
        schema = SCHEMAS[dataset]
        validated = schema.model_validate(record)

        return True, validated.model_dump(mode="json")

    except ValidationError as e:

        return False, {
            "dataset": dataset,
            "record": record,
            "error": str(e)
        }