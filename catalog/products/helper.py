from uuid import uuid7
from io import BytesIO
from aiofiles import tempfile
import asyncio
import re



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


def clean_weight(value):
    '''Tiny function to cleant he weight value issue'''
    if isinstance(value, str):
        value = value.strip().lower().removesuffix("kg").strip()
        return float(value) if value else None
    return value


def remove_all_whitespaces_from_tags(tags: str) -> str:
    """Clean the string of tags with comma seperation"""
    return re.sub(f"\s+", "", tags)