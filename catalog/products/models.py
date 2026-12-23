from pydantic import BaseModel, Field, BeforeValidator, AfterValidator, ConfigDict, create_model, model_validator
from typing import Annotated, Literal
from catalog.products.models import TYPE_MAP
from typing import Type, Self
from utils.text import Format




class ProductCreate(BaseModel):
    product_title: str = Field(max_length=255)
    product_desc: str = Field(max_length=1000)
    brand_name: str|None = Field(max_length=128, default=None)

    @model_validator(mode='after')
    def format_values(self) -> Self:
        self.product_title = Format(self.product_title).natural()
        self.product_desc = Format(self.product_desc).natural()
        self.brand_name = Format(self.brand_name).natural()
        return self



class ProductUpdate(BaseModel):
    product_title: Annotated[str | None, AfterValidator(lambda text: Format(text).natural()), Field(max_length=255, default=None)]
    product_desc: Annotated[str | None, AfterValidator(lambda text: Format(text).natural()), Field(max_length=1000, default=None)]
    brand_name: Annotated[str | None, AfterValidator(lambda text: Format(text).natural()), Field(max_length=128, default=None)]