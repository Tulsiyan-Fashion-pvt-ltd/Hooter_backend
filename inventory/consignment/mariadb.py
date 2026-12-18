from . import mariadb, models
from quart import abort


def check_response(response):
    """Raise an HTTP error if the database operation failed."""

    if isinstance(response, dict):

        if "error" in response:
            error = response["error"]
            message = str(error[0]) if isinstance(error, (tuple, list)) and error else str(error)

            if "Consignment not found" in message:
                abort(404, description=message)

            if any(value in message for value in (
                "cannot be updated",
                "cannot be confirmed",
                "Invalid",
                "required",
                "exceeds expected",
                "At least one product"
            )):
                abort(400, description=message)

            abort(500, description=message)

        if response.get("status") == "failed":
            error = response.get("error", "Database operation failed")
            message = str(error[0]) if isinstance(error, (tuple, list)) and error else str(error)

            if "Consignment not found" in message:
                abort(404, description=message)

            if any(value in message for value in (
                "cannot be updated",
                "cannot be confirmed",
                "Invalid",
                "required",
                "exceeds expected",
                "At least one product"
            )):
                abort(400, description=message)

            abort(500, description=message)

    return response


async def get_consignment_count(brand_id: str) -> dict:
    response = await mariadb.Fetch.consignment_count(brand_id)
    response = check_response(response)

    if response is None:
        abort(500, description="Could not fetch consignment count")

    return {"count": response}


async def get_consignment(
    brand_id: str,
    condition: str = None,
    consignment_id: str = None
) -> dict:

    allowed_conditions = (
        "created", "pending", "completed", "cancelled", "draft"
    )

    if condition and condition not in allowed_conditions:
        abort(400, description="Invalid consignment type")

    if consignment_id:
        response = await mariadb.Fetch.consignment(
            None, brand_id, consignment_id
        )

        if response is None:
            abort(404, description="Consignment not found")

        response = check_response(response)

    else:
        response = await mariadb.Fetch.consignment(
            condition, brand_id
        )
        response = check_response(response)

    return {
        "status": "successful",
        "data": response
    }


async def create_consignment(brand_id: str, payload: dict) -> dict:

    try:
        values = models.CreateConsignment.model_validate(payload)
        payload = values.model_dump(mode="json")

    except Exception as e:
        errors = e.errors() if hasattr(e, "errors") else str(e)
        abort(400, description=str(errors))

    response = await mariadb.Write.consignment(payload, brand_id)
    response = check_response(response)

    return {
        "status": "successful",
        "message": "Consignment created successfully",
        "consignment_id": response["consignment_id"]
    }


async def update_consignment(
    brand_id: str,
    consignment_id: str,
    update_type: str,
    payload: dict
) -> dict:

    if not consignment_id:
        abort(400, description="Consignment ID is required")

    if update_type not in ("receive", "grn"):
        abort(400, description="Invalid update type")

    if not isinstance(payload, dict):
        abort(400, description="Invalid payload")

    if update_type == "receive":

        try:
            values = models.ReceiveConsignment.model_validate(payload)
            payload = values.model_dump(mode="json")

        except Exception as e:
            errors = e.errors() if hasattr(e, "errors") else str(e)
            abort(400, description=str(errors))

        consignment_data = {
            "consignment_id": consignment_id,
            "usku_ids": payload["usku_ids"]
        }

        response = await mariadb.Update.consignment(
            consignment_data, brand_id
        )

        check_response(response)

        return {
            "status": "successful",
            "message": "Consignment quantities updated successfully"
        }

    try:
        values = models.UpdateGRN.model_validate(payload)
        payload = values.model_dump(mode="json")

    except Exception as e:
        errors = e.errors() if hasattr(e, "errors") else str(e)
        abort(400, description=str(errors))

    payload["consignment_id"] = consignment_id

    response = await mariadb.Update.grn(payload, brand_id)
    response = check_response(response)

    return {
        "status": "successful",
        "message": "GRN generated successfully",
        "grn_number": response.get("grn_number")
    }
