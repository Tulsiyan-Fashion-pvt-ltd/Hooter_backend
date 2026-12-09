from quart import Blueprint, jsonify, request, session
from utils.prerequirements import login_required, brand_required
from security_extensions import validate_csrf
from . import services
from .authorize import consignment_api_access_required

consignment = Blueprint("consignment", __name__, url_prefix="/consignment")


@consignment.get("/count")
@login_required
@brand_required
async def get_consignment_count():
    response = await services.get_consignment_count(session.get("brand"))
    return jsonify(response[0]), response[1]


@consignment.get("")
@consignment_api_access_required
@login_required
@brand_required
async def get_consignment():
    args = request.args
    consignment_id = args.get("id")
    condition = args.get("type")

    response = await services.get_consignment(session.get("brand"), condition, consignment_id)
    return jsonify(response[0]), response[1]


@consignment.post("")
@validate_csrf
@login_required
@brand_required
async def create_consignment():
    payload = await request.get_json()

    response = await services.create_consignment(session.get("brand"), payload)
    return jsonify(response[0]), response[1]


@consignment.put("")
@consignment_api_access_required
@validate_csrf
@login_required
@brand_required
async def update_consignment():
    consignment_id = request.args.get("id")
    update_type = request.args.get("type")
    payload = await request.get_json()

    response = await services.update_consignment(session.get("brand"), consignment_id, update_type, payload)
    return jsonify(response[0]), response[1]