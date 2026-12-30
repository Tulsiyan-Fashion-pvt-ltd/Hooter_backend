from pydantic import BaseModel, Field, ConfigDict, model_validator, PositiveInt, BeforeValidator
from typing import Optional, Literal, Annotated, TypedDict
from datetime import date
from utils.helper import Model



class Consignment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    supplier_id: int
    warehouse_id: int
    po: str| None = Field(max_length=64, default=None)
    arrival_date: date
    tracking_no: Optional[str] = None



class Shipment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    vehicle_no: Optional[str] = None
    transporter: Optional[str] = None
    delivery_challan_no: Optional[str] = None
    expected_delivery_date: Optional[date] = None



class ConsignmentItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    usku_id: str = Field(max_length=64)
    expected_qtt: int = Field(..., gt=0)
    uom: Literal[
        "EA", "PCS", "PAC", "BOX", "CTN", "CS", "DZ", "PAL",
        "KG", "G", "LBS", "OZ", "TN", "L", "ML", "GAL", "FLOZ",
        "M", "CM", "FT", "M2", "SQM"
    ]| None = "EA"



class CreateConsignment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    consignment: Consignment
    shipment: Shipment| None = None
    usku_ids: list[ConsignmentItem]



'''Date range for the table list'''
DateRange = TypedDict("DateRange", {'from': date, 'to': date})


class GetConsignmentsFilters(BaseModel):
    model_config = ConfigDict(extra='forbid')

    status: Literal['Pending', 'Created', 'Cancelled', 'Inward pending', 'Inward completed'] | None = None
    arrival_date: DateRange| None = None
    warehouse_id: int| None
    supplier_id: int| None
    created_at: DateRange | None = None
    updated_at: DateRange | None = None



class GetConsignments(BaseModel):
    rows: int| None = Field(le=50, ge=10, default=10)
    page: int| None = Field(ge=1, default=1)
    filters: GetConsignmentsFilters| None = None
    order: Literal['created_at', 'updated_at'] = 'updated_at'
    sort: Literal['ASC', 'DESC'] = 'DESC'



class UpdateConsignment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    consignment_id : PositiveInt
    supplier_id: PositiveInt
    warehouse_id: PositiveInt
    tracking_no: Optional[str] = None
    usku_ids: list[ConsignmentItem]
    shipment: Optional[Shipment] = None




class ConsignmentInwarding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    usku_id: str = Field(max_length=64)
    received: PositiveInt
    accepted: PositiveInt
    rejected: PositiveInt
    qc_notes: str = Field(max_length=500)
    rejection_remarks: dict[str, PositiveInt]
    batch_num: str = Field(max_length=256)
    expiry_date: date

    @model_validator(mode="after")
    def validate_quantities(self):
        if self.rejected > self.received:
            raise ValueError("Rejected quantity cannot exceed received quantity")

        if (self.accepted + self.rejected) != self.received:
            raise ValueError("Accepted & rejected stock is not matching with received stock")
        return self


class ConsignmentInwardingPayload(BaseModel):
    payload: list[ConsignmentInwarding]



class GRN(BaseModel):
    model_config = ConfigDict(extra="forbid")

    consignment_id: PositiveInt
    inspection_status: Literal["passed", "failed", "partial"]
    remarks: Optional[str] = None
    received_by: Optional[str] = None
    approved_by: Optional[str] = None

