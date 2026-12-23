from quart import Blueprint, jsonify, request, session, abort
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
    return jsonify(response)


@consignment.get("")
@login_required
@brand_required
@consignment_api_access_required
async def get_consignment():
    consignment_id = request.args.get("id")
    condition = request.args.get("type")

    response = await services.get_consignment(session.get("brand"), condition, consignment_id)
    return jsonify(response)


@consignment.post("")
@login_required
@brand_required
@validate_csrf
async def create_consignment():
    if not request.is_json:
        abort(400, description="JSON payload is required")

    payload = await request.get_json()
    if not isinstance(payload, dict):
        abort(400, description="Invalid consignment payload")

    response = await services.create_consignment(session.get("brand"), payload)
    return jsonify({"status": "success","message": "Consignment created successfully","consignment_id": response})


@consignment.put("")
@login_required
@brand_required
@consignment_api_access_required
@validate_csrf
async def update_consignment():
    consignment_id = request.args.get("id")
    update_type = request.args.get("type")

    if not consignment_id:
        abort(400, description="Consignment ID is required")

    if update_type not in ("receive", "grn"):
        abort(400, description="Invalid update type. Use receive or grn")

    if not request.is_json:
        abort(400, description="JSON payload is required")

    payload = await request.get_json()

    if not isinstance(payload, dict):
        abort(400, description="Invalid consignment payload")

    response = await services.update_consignment(session.get("brand"), consignment_id, update_type, payload)

    if update_type == "receive":
        return jsonify({"status": "success","message": "Consignment received successfully"})

    return jsonify({"status": "success","message": "Consignment completed successfully","grn_number": response})