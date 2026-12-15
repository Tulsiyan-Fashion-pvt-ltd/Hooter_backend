"""The path for the urls are going to be /platforms/amazon/auth/<endpoints>"""

from quart import Blueprint, request, jsonify, session, abort, redirect
from dotenv import load_dotenv
from urllib.parse import urlencode
import os
from utils.prerequirements import login_required, brand_required
from ..stores import mariadb
from .services import generate_state, build_amazon_authorization_url, exchange_token
from utils.encryption import TokenEncryption
import redis_cache

load_dotenv()


auth = Blueprint("amazon_auth", __name__, url_prefix="/auth")




@auth.get("/authorize")
@login_required
@brand_required
async def authorize_amazon():
    state = generate_state()
    session["state"] = state
    authorization_url = build_amazon_authorization_url(state)

    return redirect(authorization_url)


@auth.get("/login")
async def amazon_login():
    amazon_callback_uri = request.args.get("amazon_callback_uri")
    amazon_state = request.args.get("amazon_state")
    selling_partner_id = request.args.get("selling_partner_id")

    if not amazon_callback_uri or not amazon_state:
        return jsonify({"status": "error", "message": "Missing Amazon authorization parameters"}), 400

    session["amazon_callback_uri"] = amazon_callback_uri
    session["amazon_state"] = amazon_state
    session["selling_partner_id"] = selling_partner_id

    state = generate_state()
    session["amazon_login_state"] = state

    params = {
        "redirect_uri": os.environ.get("AMAZON_REDIRECT_URI"),
        "amazon_state": amazon_state,
        "state": state
    }

    return redirect(f"{amazon_callback_uri}?{urlencode(params)}")


@auth.get("/callback")
@login_required
@brand_required
async def amazon_callback():
    state = request.args.get("state")
    selling_partner_id = request.args.get("selling_partner_id")
    spapi_oauth_code = request.args.get("spapi_oauth_code")

    # Validate state
    if not state or state != session.get("amazon_login_state"):
        return jsonify({"status": "error", "message": "Invalid or missing Amazon state"}), 403

    if not selling_partner_id or not spapi_oauth_code:
        return jsonify({"status": "error", "message": "Missing selling partner ID or authorization code"}), 400

    # Exchange authorization code for tokens
    token_data = await exchange_token(spapi_oauth_code)

    refresh_token = token_data.get("refresh_token")
    access_token = token_data.get("access_token")
    expires_in = token_data.get("expires_in")

    if not refresh_token or not access_token or not expires_in:
        return jsonify({"status": "error", "message": "Amazon did not return the required tokens"}), 400

    # Store encrypted refresh token in MariaDB
    result = await mariadb.Client().insert.add_store(
        brand_id=session.get("brand"),
        selling_partner_id=selling_partner_id,
        refresh_token=refresh_token
    )

    if result["status"] == "error":
        return jsonify(result), 400

    # Store encrypted access token in Redis
    store_id = result["store_id"]
    encrypted_access_token = TokenEncryption.encrypt_token(access_token)

    await redis_cache.set(
        f"amazon:{store_id}:access_token",
        encrypted_access_token,
        expires_in=expires_in
    )

    session.pop("amazon_login_state", None)

    return jsonify({
        "status": "success",
        "message": "Amazon account connected successfully",
        "selling_partner_id": selling_partner_id,
    }), 200

