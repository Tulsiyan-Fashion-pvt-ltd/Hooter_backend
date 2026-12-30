from . import mariadb, models
from quart import abort
from . import models
from typing import Literal
from asyncmy.cursors import DictCursor
import asyncio
from traceback import print_exc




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


async def create_consignment(ctx: dict, brand_id: str, payload: dict) -> int:
    """Create new consignment with Complete status
    Returns:
        consignment_id
    """
    async with ctx['pool'].acquire() as connection:
        await connection.begin()
        try:
            async with connection.cursor(cursor=DictCursor) as cursor:
                sql_client = mariadb.Client(cursor)

                consignment_id = await sql_client.insert.consignment(brand_id, payload['consignment'])
                if payload.get('shipment'):
                    await sql_client.insert.consignment_shipment(consignment_id, payload['shipment']) 
                await sql_client.insert.consingment_items(consignment_id, payload['usku_ids'])
                await connection.commit()
        except Exception as e:
            print_exc()
            await connection.rollback()
            raise Exception(e.args[0])
    return consignment_id


async def get_consignments(ctx: dict, brand_id: str, arguments: dict):
    '''Get consignment pages
    Returns:
        dict[
            Literal['consignments', 'pages'],
            dict
        ]
    '''
    offset = (arguments['page']-1) * arguments['rows']
    async with ctx['pool'].acquire() as connection:
        await connection.begin()
        try:
            async with connection.cursor(DictCursor) as cursor:
                sql_client = mariadb.Client(cursor)
                consignments = await sql_client.fetch.consignments(
                        brand_id, 
                        limit=arguments.get('rows'),
                        offset=offset,
                        filters=arguments.get('filters'),
                        order=arguments.get('order'),
                        sort=arguments.get('sort')
                    )

                total_consinments = await sql_client.fetch.total_consignments(brand_id)
                await connection.commit()
        except Exception as e:
            await connection.rollback()
            print_exc()
            raise Exception(e.args[0])
    total_pages = total_consinments//arguments['rows']
    page = {
        "current_page": arguments['page'],
        "current_rows": len(consignments),
        "rows_per_page": arguments['rows'],
        "total_items": total_consinments,
        "total_pages": total_pages,
        "has_next_page": True if arguments['page'] < total_pages else False,
        "has_prev_page": False if arguments['page'] <= 1 else True
    }
    return {"consignments": consignments, "pagitation": page}


async def get_consignment(ctx: dict, consignment_id: int) -> dict:
    '''Get consignment details'''
    async with ctx['pool'].acquire() as connection:
        await connection.begin()
        try:
            async with connection.cursor(DictCursor) as cursor:
                sql_client = mariadb.Client(cursor)

                headers = await sql_client.fetch.consignment_headers(consignment_id)
                items = await sql_client.fetch.consignment_items(consignment_id)
                print(items)
            await connection.commit()
        except Exception as e:
            await connection.rollback()
            raise Exception(e.args[0])
    return {"headers": headers, "items": items}



# async def update_consignment(brand_id: str, consignment_id: str, update_type: str, payload: dict):
#     if not consignment_id:
#         abort(400, description="Consignment ID is required")

#     if update_type == "receive":
#         try:
#             values = models.ReceiveConsignment.model_validate(payload)
#             payload = values.model_dump(mode="json")

#         except Exception as e:
#             errors = e.errors() if hasattr(e, "errors") else str(e)
#             abort(422, description=str(errors))

#         consignment_data = {
#             "consignment_id": consignment_id,
#             "usku_ids": payload["usku_ids"]
#         }

#         response = await mariadb.Update.consignment(consignment_data, brand_id)
#         check_response(response)
#         return

#     if update_type == "complete":
#         try:
#             values = models.CompleteConsignment.model_validate(payload)
#             payload = values.model_dump(mode="json")

#         except Exception as e:
#             errors = e.errors() if hasattr(e, "errors") else str(e)
#             abort(422, description=str(errors))

#         payload["consignment_id"] = consignment_id

#         response = await mariadb.Update.complete_consignment(payload, brand_id)
#         response = check_response(response)
#         return response["grn_number"]

#     abort(400, description="Invalid update type. Use receive or complete")