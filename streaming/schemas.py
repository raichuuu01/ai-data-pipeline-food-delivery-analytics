from pydantic import BaseModel, Field, ConfigDict
from datetime import datetime, date
from typing import Optional
from decimal import Decimal


class Order(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: int = Field(gt=0)
    order_timestamp: datetime
    order_date: date
    user_id: int = Field(gt=0)
    r_id: int = Field(gt=0)
    restaurant_city: Optional[str] = None
    cuisine: Optional[str] = None
    items_count: int = Field(ge=0)
    sales_qty: int = Field(ge=0)
    subtotal: Decimal = Field(ge=0)
    discount: Decimal = Field(ge=0)
    delivery_fee: Decimal = Field(ge=0)
    gst: Decimal = Field(ge=0)
    sales_amount: Decimal = Field(ge=0)
    currency: str
    payment_method: str
    order_status: str

    customer_rating: Optional[float] = Field(
        default=None, ge=0, le=5
    )

    delivery_time_min: Optional[float] = Field(
        default=None, ge=0
    )


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_item_id: int = Field(gt=0)
    order_id: int = Field(gt=0)
    r_id: int = Field(gt=0)

    # Food ID is an alphanumeric string
    f_id: str = Field(min_length=1)

    price: Decimal = Field(ge=0)
    quantity: int = Field(gt=0)
    line_amount: Decimal = Field(ge=0)


class Review(BaseModel):
    model_config = ConfigDict(extra="forbid")

    review_id: int = Field(gt=0)
    order_id: int = Field(gt=0)
    user_id: int = Field(gt=0)
    restaurant_id: int = Field(gt=0)
    rating: float = Field(ge=1, le=5)
    comment: Optional[str] = None
    review_date: date