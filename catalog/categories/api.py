from quart import Blueprint, jsonify, request, Response
from utils.prerequirements import login_required, brand_required
from . import services

categories = Blueprint("categories", __name__, url_prefix = "/categories")


@categories.get("/top")
@login_required
@brand_required
async def list_top_level_categories():
    categories = await services.top_level_categories()
    return jsonify(categories[0]), categories[1]


@categories.get("/next/<path:id>")
@login_required
@brand_required
async def sub_categories(id):
    categories = await services.next_level_categories(id)
    
    return jsonify(categories[0]), categories[1]



@categories.get('/attributes/<path:type_id>')
@login_required
@brand_required
async def get_attribute_fields(type_id):
    """
    RETURNS THE PRODUCT ATTRIBUTE
    some data are category specific soo for the front end to show them, it has to fetch it first
    this route will provide the data fields which for category specific attributes
    """
    result = await services.get_product_attributes(type_id)
    return jsonify(result[0]), result[1]



# get the xlsx sheet for bulk upload
@categories.get('/bulk-excel-sheet/<path:id>')
@login_required
@brand_required
async def get_bulk_upload_sheet(id):
    """
    DOWNLOAD FUNCTION FOR THE XLSX EXCEL SHEET
    """
    vertical = request.args.get("vertical", type=int)

    bulk_sheet = await services.get_product_bulkupload_workbook(id, vertical)
    print(bulk_sheet)
    if type(bulk_sheet) == tuple:
        return jsonify(bulk_sheet[0]), bulk_sheet[1]

    return  Response(bulk_sheet, 
                     mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                     headers={
                        "Content-Disposition": f"attachment; filename=categories_{id}.xlsx"
                })