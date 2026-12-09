
from quart import current_app, session, jsonify, request
from asyncmy.cursors import DictCursor
from traceback import print_exc
from functools import wraps
from inspect import signature
from async_lru import alru_cache


@alru_cache(maxsize=128, ttl=500)
async def consignment_access(consignment_id: str, brand_id: str) -> bool:
    """Checks whether the consignment belongs to the specified brand."""

    pool = current_app.pool

    async with pool.acquire() as connection:
        try:
            async with connection.cursor(cursor=DictCursor) as cursor:
                query = """
                    SELECT 1
                    FROM consignment
                    WHERE consignment_id = %s AND brand_id = %s
                """
                values = (consignment_id, brand_id)

                await cursor.execute(query, values)
                belongs = await cursor.fetchone()

                return bool(belongs)

        except Exception as e:
            print(e)
            print_exc()
            return "error"


def consignment_access_required(func):
    """Runs the function only if the consignment belongs to the brand."""

    consignment_id_index = (1 if next(iter(signature(func).parameters), None) == "self" else 0)
    @wraps(func)
    async def wrapper(*args, **kwargs):
        has_access = await consignment_access(args[consignment_id_index], session.get("brand"))

        if has_access is True:
            return await func(*args, **kwargs)

        raise Exception(
            "unauthorized",
            "Consignment ID does not belong to the logged-in brand"
        )

    return wrapper


def consignment_api_access_required(func):
    """Checks consignment access for API routes using the id query parameter."""

    @wraps(func)
    async def wrapper(*args, **kwargs):
        consignment_id = request.args.get("id")

        if not consignment_id:
            return await func(*args, **kwargs)

        try:
            has_access = await consignment_access(consignment_id, session.get("brand"))

            if has_access is True:
                return await func(*args, **kwargs)

            elif has_access is False:
                return jsonify({
                    "status": "unauthorized",
                    "message": "Invalid consignment ID for the brand"
                }), 401

            return jsonify({"status": "error", "message": "Unexpected internal server error occurred"}), 500

        except Exception as e:
            print_exc()
            print(e)

            return jsonify({"status": "error", "message": "Unexpected internal server error occurred"}), 500

    return wrapper
