from datetime import datetime

from pydantic import BaseModel, Field


class SaleEvent(BaseModel):
    sale_id: str = Field(..., description="Unique sale identifier (UUID)")
    dealership_id: int = Field(..., description="Dealership numeric identifier")
    vin: str = Field(..., min_length=17, max_length=17, description="17-character VIN")
    sale_price: float = Field(..., gt=0, description="Sale price in USD")
    sale_timestamp: datetime = Field(..., description="ISO 8601 datetime of the sale")
