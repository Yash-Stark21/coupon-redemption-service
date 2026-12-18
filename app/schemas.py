from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class CouponType(str, Enum):
    STANDARD = "STANDARD"
    STACKABLE = "STACKABLE"


def _strip_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must not be empty or whitespace")
    return cleaned


class CreateCouponRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=64)
    max_redemptions: int = Field(..., gt=0, le=2_147_483_647)
    discount_percent: Decimal = Field(
        ...,
        gt=Decimal("0"),
        le=Decimal("100"),
        decimal_places=2,
    )
    expires_at: datetime
    type: CouponType

    @field_validator("code")
    @classmethod
    def validate_code(cls, v: str) -> str:
        return _strip_non_empty(v, "code")

    @field_validator("expires_at")
    @classmethod
    def normalize_expires_at(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


class CouponResponse(BaseModel):
    code: str
    type: CouponType
    max_redemptions: int
    redeemed_count: int
    remaining: int
    discount_percent: float
    expires_at: datetime


class RedeemRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "code": "coupon1",
                "customer_id": "cust-1",
                "order_id": "ord-1",
            }
        }
    )

    code: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Coupon code to redeem (e.g. coupon1 or scoupon1)",
    )
    customer_id: str = Field(..., min_length=1, max_length=128)
    order_id: str = Field(..., min_length=1, max_length=128)

    @field_validator("code")
    @classmethod
    def validate_code(cls, v: str) -> str:
        return _strip_non_empty(v, "code")

    @field_validator("customer_id")
    @classmethod
    def validate_customer_id(cls, v: str) -> str:
        return _strip_non_empty(v, "customer_id")

    @field_validator("order_id")
    @classmethod
    def validate_order_id(cls, v: str) -> str:
        return _strip_non_empty(v, "order_id")


class RedeemSuccessResponse(BaseModel):
    success: bool = True
    remaining: int
    code: str
    discount_percent: float
    order_id: str
    redemption_id: int


class ReversedCouponDetail(BaseModel):
    coupon_code: str
    slots_returned: int
    redeemed_count: int
    remaining: int


class CancelOrderResponse(BaseModel):
    order_id: str
    reversed: bool
    reason: str | None = None
    reversed_coupons: list[ReversedCouponDetail] = Field(default_factory=list)


class HealthResponse(BaseModel):
    status: str
    instance_id: str
    pid: int
    database: str


class ErrorResponse(BaseModel):
    success: bool = False
    error: str
    message: str
    original_status: int | None = None
    original_response: dict[str, Any] | None = None
