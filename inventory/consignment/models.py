
from pydantic import BaseModel, Field, ConfigDict, model_validator
from typing import Optional, Literal
from datetime import date

class ConsignmentItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    po: Optional[str] = None
    expected_qtt: int = Field(..., gt=0)
    uom: Literal[
        "EA", "PCS", "PAC", "BOX", "CTN", "CS", "DZ", "PAL",
        "KG", "G", "LBS", "OZ", "TN", "L", "ML", "GAL", "FLOZ",
        "M", "CM", "FT", "M2", "SQM"
    ] = "EA"
    batch_num: Optional[str] = None
    expiry_date: Optional[date] = None


class Shipment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    vehicle_no: Optional[str] = None
    transporter: Optional[str] = None
    delivery_challan_no: Optional[str] = None
    expected_delivery_date: Optional[date] = None
    arrival_date: Optional[date] = None


class CreateConsignment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    supplier_id: int
    warehouse_id: int
    tracking_no: Optional[str] = None
    usku_ids: dict[str, ConsignmentItem]
    shipment: Optional[Shipment] = None

    @model_validator(mode="after")
    def validate_items(self):
        if len(self.usku_ids) != 1:
            raise ValueError("Only one product is allowed per consignment")
        return self


class ReceivedItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    received: int = Field(..., ge=0)
    rejected: int = Field(..., ge=0)

    @model_validator(mode="after")
    def validate_quantities(self):
        if self.rejected > self.received:
            raise ValueError("Rejected quantity cannot exceed received quantity")
        return self


class GRN(BaseModel):
    model_config = ConfigDict(extra="forbid")

    inspection_status: Literal["passed", "failed", "partial"]
    remarks: Optional[str] = None
    received_by: Optional[str] = None
    approved_by: Optional[str] = None


class UpdateConsignment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    usku_ids: dict[str, ReceivedItem]
    grn: GRN

    @model_validator(mode="after")
    def validate_items(self):
        if len(self.usku_ids) != 1:
            raise ValueError("Only one product is allowed per consignment")
        return self
