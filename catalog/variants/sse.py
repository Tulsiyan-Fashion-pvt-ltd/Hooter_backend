import asyncio
import json
from quart import Blueprint,url_for, request, Response, jsonify, current_app
from . import services
from time import time
from arq.jobs import Job, JobStatus

product_sse = Blueprint("product_sse", __name__, url_prefix = "/events")


# 1. SSE Endpoint that the client connects to
@product_sse.get("/<job_id>")
async def xlsx_upload_stream(job_id):
    """SSE generator which sustains the http connection with the api """
    if "text/event-stream" not in request.headers.get("Accept", ""):
        return jsonify({"status": "failed", "message": "Expected event stream"}), 406

    arq = current_app.arq
    job = Job(job_id, arq)
    status = await job.status()
    if status == JobStatus.not_found:
       return jsonify({'status': 'failed', 'message': 'job_id not found'}), 422


    async def event_generator():      
        async with arq.pubsub(ignore_subscribe_messages=True) as pubsub:
            await pubsub.subscribe(f"job:{job_id}")

            if await job.status() in  [JobStatus.complete]:
                yield (f"""event: pending\ndata: {json.dumps(await job.result())}\n\n""")
                return
                
            async for message in pubsub.listen():
                data = message['data'].decode('utf-8')
                if data == 'exit':
                    yield (f"""event: completed\ndata: {json.dumps(await job.result())}\n\n""")
                    return
                yield (f"""event: pending\ndata: {data}\n\n""")


    return Response(
        event_generator(),
        content_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )