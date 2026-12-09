
from . import mariadb, models
from traceback import print_exc


async def get_consignment_count(brand_id: str) -> tuple[dict, int]:
    """Fetch the consignment counts for a brand."""
    try:
        response = await mariadb.Fetch().consignment_count(brand_id)
        if response == "error":
            return {"status": "failed", "message": "Could not fetch consignment count"}, 500
        return {"count": response}, 200

    except Exception as e:
        print(e)
        print_exc()
        return {"status": "failed", "message": "Error occurred while fetching consignment count"}, 500


async def get_consignment(brand_id: str, condition: str = None,
                          consignment_id: str = None) -> tuple[dict, int]:
    """Fetch a specific consignment or list consignments."""
    try:
        allowed_conditions = ("created", "pending", "completed", "cancelled", "draft")

        if condition and condition not in allowed_conditions:
            return {"status": "failed", "message": "Invalid consignment type"}, 400

        if consignment_id:
            response = await mariadb.Fetch().consignment(None, brand_id, consignment_id)
            if response == "error":
                return {"status": "failed", "message": "Could not fetch consignment"}, 500
            if response is None:
                return {"status": "failed", "message": "Consignment not found"}, 404

        else:
            response = await mariadb.Fetch().consignment(condition, brand_id)
            if response == "error":
                return {"status": "failed", "message": "Could not fetch consignments"}, 500
        return {"status": "successful", "data": response}, 200

    except Exception as e:
        print(e)
        print_exc()
        return {"status": "failed", "message": "Error occurred while fetching consignment"}, 500


async def create_consignment(brand_id: str, payload: dict) -> tuple[dict, int]:
    """Create a consignment with its item and shipment details."""
    try:
        try:
            values = models.CreateConsignment(**payload)
        except Exception as e:
            return {
                "status": "failed",
                "message": "Invalid consignment payload",
                "errors": [
                    {
                        "field": error.get("loc"),
                        "message": error.get("msg")
                    }
                    for error in e.errors()
                ]
            }, 422

        payload = values.model_dump(mode="json")

        response = await mariadb.Write().consignment(payload, brand_id)
        if response == "error" or response is None:
            return {"status": "failed", "message": "Could not create consignment"}, 500

        return {
            "status": "successful",
            "message": "Consignment created successfully",
            "consignment_id": response
        }, 200

    except Exception as e:
        print(e)
        print_exc()
        return {"status": "failed", "message": "Error occurred while creating consignment"}, 500


async def update_consignment(brand_id: str, consignment_id: str,
                             update_type: str,
                             payload: dict) -> tuple[dict, int]:
    """Update received quantities and generate GRN for a consignment."""
    try:
        if not consignment_id:
            return {"status": "failed", "message": "Consignment ID is not provided"}, 400
        if update_type not in ("partial", "completed"):
            return {"status": "failed", "message": "Invalid consignment update type"}, 400

        try:
            values = models.UpdateConsignment(**payload)
        except Exception as e:
            return {
                "status": "failed",
                "message": "Invalid consignment payload",
                "errors": [
                    {
                        "field": error.get("loc"),
                        "message": error.get("msg")
                    }
                    for error in e.errors()
                ]
            }, 422

        payload = values.model_dump(mode="json")
        usku_items = [
            {
                "usku_id": usku_id,
                "received": item["received"],
                "rejected": item["rejected"]
            }
            for usku_id, item in payload["usku_ids"].items()
        ]

        # The database enum does not contain 'partial'.
        consignment_status = (
            "pending" if update_type == "partial" else "completed"
        )

        consignment_data = {
            "consignment_id": consignment_id,
            "status": consignment_status,
            "usku_ids": usku_items,
            "grn": payload["grn"]
        }

        response = await mariadb.Update().consignment(consignment_data, brand_id)

        if response == "not found":
            return {"status": "failed", "message": "Consignment not found"}, 404

        if response == "not allowed":
            return {"status": "failed", "message": "Consignment cannot be updated"}, 400

        if response == "error" or response is None:
            return {"status": "failed", "message": "Could not update consignment"}, 500

        return {
            "status": "successful",
            "message": "Consignment updated successfully",
            "grn_number": response
        }, 200

    except Exception as e:
        print(e)
        print_exc()
        return {"status": "failed", "message": "Error occurred while updating consignment"}, 500
