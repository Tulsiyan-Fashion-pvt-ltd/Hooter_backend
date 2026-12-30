from quart import Blueprint, jsonify, request, session, abort, current_app
from utils.prerequirements import login_required, brand_required
from security_extensions import validate_csrf
from . import services, models
from .authorize import consignment_api_access_required
from pydantic import ValidationError

consignments = Blueprint("consignments", __name__, url_prefix="/consignments")


@consignments.get("/count")
@login_required
@brand_required
async def get_consignment_count():
    response = await services.get_consignment_count(session.get("brand"))
    return jsonify(response)


@consignments.get("")
@login_required
@brand_required
async def get_consignments():
    try:
        arguments = models.GetConsignments.model_validate(request.args).model_dump()
        consignments = await services.get_consignments(current_app.ctx, session.get('brand'), arguments)
    except ValidationError as e:
        return jsonify({'status': 'failed', 'message': 'Invalid payload', 'error': e.errors(include_context=False)}), 422
    except Exception as e:
        return jsonify({'status': 'failed', 'message': 'Could not fetch the consignments', 'error': e.args[0]}), 500
    return jsonify(consignments), 200


@consignments.get('/<int:consignment_id>')
@login_required
@brand_required
@consignment_api_access_required
async def get_consignment(consignment_id: int):
    try:
        consignment = await services.get_consignment(current_app.ctx, consignment_id)
    except Exception as e:
        return jsonify({'status': 'failed', 'message': 'Could not fetch consignment details', 'error': e.args[0]}), 500
    return jsonify(consignment)
    


@consignments.post("")
@login_required
@brand_required
@validate_csrf
async def create_consignment():
    payload = await request.get_json()
    try:
        payload = models.CreateConsignment.model_validate(payload).model_dump()
        consignment_id = await services.create_consignment(current_app.ctx, session.get('brand'), payload)
    except ValidationError as e:
        return jsonify({'status': 'failed', 'message': 'Invalid payload in the request', 'error': e.errors(include_context=False)}), 422
    except Exception as e:
        return jsonify({'status': 'failed', 'message': 'Could not create the consignment', 'error': e.args[0]}), 500
    
    return jsonify({"status": "success", "message": "Consignment created successfully", "consignment_id": consignment_id}), 200


@consignments.put("")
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