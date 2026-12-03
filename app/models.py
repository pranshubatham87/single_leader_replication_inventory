from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

class InventoryItemCreate(BaseModel):
    sku: str = Field(..., description="Unique Stock Keeping Unit identifier")
    name: str = Field(..., description="Name of the catalog item")
    available_stock: int = Field(..., ge=0, description="Available on-hand count")
    unit_price: float = Field(..., gt=0.0, description="Price per unit")

class InventoryReservationRequest(BaseModel):
    client_session_id: str = Field(..., description="Unique client session identifier")
    quantity_to_reserve: int = Field(..., gt=0, description="Units to subtract")
    durability_mode: Optional[str] = Field(
        default="async", 
        description="Write durability mode: 'async', 'sync', or 'semi_sync'"
    )

class InventoryReservationResponse(BaseModel):
    sku: str
    reserved_quantity: int
    remaining_stock: int
    transaction_lsn: str = Field(..., description="PostgreSQL Log Sequence Number of commit")
    server_timestamp: datetime

class OrderDetailResponse(BaseModel):
    sku: str
    name: str
    available_stock: int
    data_source_node: str
    node_replay_lsn: str
    lsn_distance_bytes: int
