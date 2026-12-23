from quart import current_app, session, request, abort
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
                await cursor.execute(query, (consignment_id, brand_id))
                belongs = await cursor.fetchone()

                return bool(belongs)

        except Exception:
            print_exc()
            return "error"


def consignment_access_required(func):
    """Runs the function only if the consignment belongs to the brand."""

    consignment_id_index = (
        1 if next(iter(signature(func).parameters), None) == "self" else 0
    )

    @wraps(func)
    async def wrapper(*args, **kwargs):
        has_access = await consignment_access(
            args[consignment_id_index], session.get("brand")
        )

        if has_access is True:
            return await func(*args, **kwargs)

        if has_access is False:
            abort(
                401,
                description="Consignment ID does not belong to the logged-in brand"
            )

        abort(500, description="Unexpected internal server error")

    return wrapper


def consignment_api_access_required(func):
    """Checks consignment access for API routes using the id query parameter."""

    @wraps(func)
    async def wrapper(*args, **kwargs):
        consignment_id = request.args.get("id")

        if not consignment_id:
            return await func(*args, **kwargs)

        has_access = await consignment_access(
            consignment_id, session.get("brand")
        )

        if has_access is True:
            return await func(*args, **kwargs)

        if has_access is False:
            abort(401, description="Invalid consignment ID for the brand")

        abort(500, description="Unexpected internal server error")

    return wrapper