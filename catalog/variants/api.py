from quart import Blueprint, session, request, jsonify, Response, abort, url_for, current_app
from catalog.products import mariadb
from catalog.categories import mongodb as categories
from catalog.categories.services import get_product_attributes
from utils.prerequirements import login_required, brand_required
import asyncio
from config import _platforms
from . import services
from traceback import print_exc
from uuid import uuid4
from .sse import product_sse
from .authorize import product_api_access_required, product_access_required
from security_extensions import validate_csrf
from . import models
from os import getenv
from dotenv import load_dotenv
from .channels.routes import product_channels
from pydantic import ValidationError

load_dotenv()

products = Blueprint("products", __name__, url_prefix = "/products")
products.register_blueprint(product_sse)
products.register_blueprint(product_channels)



# check if the user has even added a single catalog or not.
@products.get('/exists')
@login_required
@brand_required
async def if_catalog_exists():
    is_catalog = await mariadb.Client().fetch.is_exists_catalog(session.get('brand'))
    if is_catalog == True:
        return jsonify({"catalog": "available"})
    else:
        return jsonify({"catalog": "unavailable"})



@products.post('/')
@validate_csrf
@login_required
@brand_required
async def upload_product():
    category_id = request.args.get('type-id', type=str)
    if not category_id:
        return {'status': 'rejected', 'message': 'Category ID is not provided', 'code': '97f35e29'}, 422

    payload = await request.json
    try:
        payload = models.ProductCreate.model_validate(payload, extra='forbid').model_dump()
    except ValidationError as e:
        return {'status': 'failed', 'message': 'Invalid payload', 'error': e.errors(include_context=False)}, 422

    try:
        product_id = await services.upload_product(current_app.ctx, session.get('brand'), category_id, payload)
        return jsonify({'status': 'successful', 'message': 'Product created successfully', 'product_id': product_id}), 200
    except Exception as e:
        print(e)
        return jsonify({'status': 'failed', 'message': 'Error occured while creating product', 'error': e.args[0]}), 500



# upload single catalog to the hooter backend
@products.post('/single')
@validate_csrf
@login_required
@brand_required
async def upload_single_catalog():
    """
    UPLOAD SINGLE PRODUCT TO THE CATALOG
    """
    category_id = request.args.get('type-id', type=str)

    if not category_id:
        return {'status': 'rejected', 'message': 'Category ID is not provided', 'code': '97f35e29'}, 422

    payload = await request.get_json()
    listing_attributes = dict(payload.get('listing_attributes'))
    product_attributes = dict(payload.get("category_attributes"))
    product_attribute = await get_product_attributes(category_id)

    try:
        ProductDetailsModel = models.buildProductAttributeModel(product_attribute[0].get('category_attributes'))

        listing_attributes = models.ListingAttributesModel.model_validate(listing_attributes).model_dump()
        product_attributes = ProductDetailsModel.model_validate(product_attributes).model_dump()
    except ValueError as e:
        print('code: 24cca3b7', "error", e)
        print_exc()
        return {'status': 'failed', 'message': 'Invalid payload', 'code': '24cca3b7', 'error': e.errors()}, 400


    try:
        """creating product in the system"""
        response = await services.create_product(session.get('brand'), 
                                        listing_attributes = listing_attributes,
                                       category_attributes = product_attributes,
                                       category_id = category_id
                                    )

        return jsonify(response[0]), response[1]
    except Exception as e:
        return {'status': 'failed', 'message': 'Could not upload the product', 'error': str(e)}, 500



@products.post('/bulk')
@validate_csrf
@login_required
@brand_required
async def upload_bulk_catalog():
    """
    Recieves the bulk product xlsx sheet and runs a job to upload them one by one and returns a 
    server side event(sse) url if the background job runs successfully without any error
    """
    type_id = request.args.get("type-id", type=str)
    file_payload = await request.files
    xlsx_sheet = file_payload.get("sheet")

    '''checking the payload and files'''
    if type_id is None:
        return jsonify({"status": "invalid request", "message": "type id not provided"}), 400
    
    # checking the filename should be .xlsx file
    if not xlsx_sheet :
        return jsonify({"status": "invalid request", "message": "no sheet provided"}), 400
    
    if not xlsx_sheet.filename.endswith(".xlsx"):
        return jsonify({"status": "invalid sheet", "error": "file should have .xlsx extension"}), 415
    

    '''RUNNING JOB TO UPLOAD THE PRODUCTS INTO THE SYSTEM'''
    try:
        job_id = str(uuid4().hex)
        xlsx_sheet.seek(0)
        sheet_data = xlsx_sheet.stream.read()

        await current_app.arq.enqueue_job('upload_xlsx', sheet_data, type_id, session.get('brand'),_job_id=job_id)

        return jsonify({"status": "successful", "message": "XLSX sheet receieved to upload the products", 
                        "sse_url": getenv('APP_DOMAIN') + url_for("catalog.products.product_sse.xlsx_upload_stream", job_id=job_id)}), 200

    except Exception as e:
        print(e)
        print_exc()
        print(f"error occuired while scheduling the tasks for xlsx products upload")
        return jsonify({"status": "failed", "message": "error occured while scheduling product uploads from the file"}), 500



@products.get('/error_sheet/<job_id>')
@login_required
@brand_required
async def send_error_sheet(job_id):
    """
    Downloads the xlsx error sheet for the given job id
    """
    if not await current_app.arq.exists(f"error_excel_sheet:{job_id}"):
        return jsonify({'status': 'failed', 'message': 'No error sheet available'}), 422


    error_sheet = await current_app.arq.get(f'error_excel_sheet:{job_id}')    
    if error_sheet:
        return Response(error_sheet, mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        headers={"Content-Disposition": "attachment; filename=error_sheet.xlsx"})
    else:
        return abort(404)


@products.get("/counts")
@login_required
@brand_required
async def get_catlog_counts():
    """
    SERVING THE COUNT OF UPLOADED CATALOG
    Returns:
        total, pending and completed stock count
    """
    brand_id = session.get("brand")
    catalog_counts = await mariadb.Client().fetch.catalog_upload_count(brand_id)
    
    if "error" == catalog_counts:
        return jsonify({"status": "failed", "message": "Could not fetch the catalog data"}), 500
    
    return jsonify({"count": catalog_counts}), 200


@products.get("")
@login_required
@brand_required
async def list_products():
    """
    SERVING THE LISTS OF UPLOADED CATALOG
    """
    args = request.args
    status = args.get('status')
    category = args.get('category')
    rows = args.get('rows')
    page = args.get('page')
    order = args.get('order')

    brand_id = session.get("brand")
    catalog_list_response = await services.get_products(brand_id, status, category, rows, page, order)
    return jsonify(catalog_list_response[0]), catalog_list_response[1]



@products.get("/<usku_id>")
@login_required
@brand_required
@product_api_access_required
async def show_product(usku_id: str):
   service = await services.get_product(usku_id)
   return jsonify(service[0]), service[1]



@products.delete("/<usku_id>")
@validate_csrf
@login_required
@brand_required
@product_api_access_required
async def delete_product(usku_id: str):
    '''Deletes the specified usku id9'''
    # print(usku_id)
    if not usku_id:
        return jsonify({"status": "invalid request", "message": "usku-id not provided"}), 400
    
    logic_response = await services.delete_product(usku_id)
    return jsonify(logic_response[0]), logic_response[1]



@products.patch("/<usku_id>")
@validate_csrf
@login_required
@brand_required
@product_api_access_required
async def update_catalog_data(usku_id):
    """
    UPDATES THE CATALOG PRODUCT DATA
    """
    payload = await request.get_json()
    type_id = await mariadb.Client().fetch.product_category_id(usku_id)
    type_id.get('value')

    if type_id == None:
        return jsonify({"status": "failed", "message": "Could not fetch the category ID of the product", 'error': type_id.get('error'), 'code': '931aeb08'}), 400

    '''Need to check if the altered data is a mandatory field and the value is none.
    If so then the operation can not happen
    '''
    try:
        payload = models.productUpdatePayloadModel.model_validate(payload).model_dump(exclude_unset=True)

        listing_attributes = payload.get('listing_attributes')
        category_attributes = payload.get('category_attributes')
    except ValueError as e:
        return jsonify({'status': 'failed', "message": "Invalid Payload", "errors": e.errors(), "code": "ca6d51ad"}), 422
    except Exception as e:
        print(e)
        return jsonify({'status': 'failed', "message": "Unexpected Error while checking payload", "errors": str(e), "code": "22ff45ba"}), 422
    
    payload_schema = await asyncio.gather(categories.Client().fetch.listing_schema(),
                                      categories.Client().fetch.category_schema(type_id))
    
    try:
        if listing_attributes is not None:
            ListingAttributeModel = models.createUpdateProductAttributeModel(payload_schema[0].get('attributes'))
            listing_attributes = ListingAttributeModel.model_validate(listing_attributes).model_dump(exclude_unset=True)

        if category_attributes is not None:
            CategoryAttributeModel = models.createUpdateProductAttributeModel(payload_schema[1].get('attributes'))
            category_attributes = CategoryAttributeModel.model_validate(category_attributes).model_dump(exclude_unset=True)

    except ValueError as e:
        return jsonify({'status': 'failed', "message": "Invalid Payload", "errors": e.errors(), "code": "74fb7ffd"}), 422
    except Exception as e:
        print(e)
        print_exc()
        return jsonify({'status': 'failed', "message": "Unexpected Error while checking payload", "errors": str(e), "code": "623a8238"}), 422
    
    response = await services.update_product(usku_id, listing_attributes, category_attributes)
    return jsonify(response[0]), response[1]



@products.get("/uploaded-categories")
@login_required
@brand_required
async def get_brand_uploaded_categories():
    """Gets the uploaded category from the brand"""
    categories = await mariadb.Client().fetch.uploaded_product_category(session.get('brand'))
    if categories.get('error'):
        return jsonify({'status': 'failed', 'message': 'Could not fetch the uploaded product categories'}), 500

    return jsonify({'status': 'successful', 'categories': categories.get('categories')}), 200