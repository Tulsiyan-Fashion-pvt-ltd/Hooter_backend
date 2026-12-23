from . import mariadb, models
from quart import abort


def check_response(response):
    """Check the MariaDB response and handle errors."""

    if response is None:
        abort(500, description="Database operation returned no response")

    if isinstance(response, dict):
        error = response.get("error")

        if error or response.get("status") == "failed":
            error = error or "Database operation failed"

            if isinstance(error, (tuple, list)) and error:
                if error[0] == 1062:
                    abort(409, description="Duplicate record")

                message = str(error[0])
            else:
                message = str(error)

            if "Consignment not found" in message:
                abort(404, description=message)

            if any(value in message for value in (
                "Invalid", "required", "cannot be updated",
                "cannot be confirmed", "exceeds expected",
                "At least one product"
            )):
                abort(400, description=message)

            abort(500, description=message)

    return response


async def get_consignment_count(brand_id: str):
    response = await mariadb.Fetch.consignment_count(brand_id)
    return check_response(response)


async def get_consignment(brand_id: str, condition: str = None, consignment_id: str = None):
    allowed_conditions = ("created", "pending", "completed", "cancelled", "draft")

    if condition and condition not in allowed_conditions:
        abort(400, description="Invalid consignment type")

    response = await mariadb.Fetch.consignment(None if consignment_id else condition, brand_id, consignment_id)
    if consignment_id and response is None:
        abort(404, description="Consignment not found")

    return check_response(response)


async def create_consignment(brand_id: str, payload: dict):
    try:
        values = models.CreateConsignment.model_validate(payload)
        payload = values.model_dump(mode="json")

    except Exception as e:
        errors = e.errors() if hasattr(e, "errors") else str(e)
        abort(422, description=str(errors))

    response = await mariadb.Write.consignment(payload, brand_id)
    response = check_response(response)

    return response["consignment_id"]


async def update_consignment(brand_id: str, consignment_id: str, update_type: str, payload: dict):
    if not consignment_id:
        abort(400, description="Consignment ID is required")

    if update_type == "receive":
        try:
            values = models.ReceiveConsignment.model_validate(payload)
            payload = values.model_dump(mode="json")

        except Exception as e:
            errors = e.errors() if hasattr(e, "errors") else str(e)
            abort(422, description=str(errors))

        consignment_data = {
            "consignment_id": consignment_id,
            "usku_ids": payload["usku_ids"]
        }

        response = await mariadb.Update.consignment(consignment_data, brand_id)
        check_response(response)
        return

    if update_type == "complete":
        try:
            values = models.CompleteConsignment.model_validate(payload)
            payload = values.model_dump(mode="json")

        except Exception as e:
            errors = e.errors() if hasattr(e, "errors") else str(e)
            abort(422, description=str(errors))

        payload["consignment_id"] = consignment_id

        response = await mariadb.Update.complete_consignment(payload, brand_id)
        response = check_response(response)
        return response["grn_number"]

    abort(400, description="Invalid update type. Use receive or complete")