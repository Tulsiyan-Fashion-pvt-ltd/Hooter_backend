from uuid import uuid7
from io import BytesIO
from aiofiles import tempfile
import asyncio


def create_usku() -> str:
    """
    GENERATES USKU_ID
    """
    uuid = str(int(uuid7()))
    suffix = 'usku-'
    id= suffix+uuid
    return id



async def store_temp_error_excel_sheet(sheet: BytesIO) -> str:
    async with tempfile.NamedTemporaryFile(mode='wb', delete=False, suffix='xlsx') as file:
        await file.write(sheet.getbuffer())
        filename =  file.name
    return filename