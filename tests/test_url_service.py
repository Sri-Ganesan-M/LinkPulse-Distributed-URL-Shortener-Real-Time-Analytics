from unittest.mock import AsyncMock, patch

import pytest

from url_shorten_project.services.url_service import create_short_url


@pytest.mark.asyncio
async def test_create_short_url():

    with (
        patch(
            "url_shorten_project.services.url_service.generate_id",
            new_callable=AsyncMock
        ) as mock_generate_id,
        patch(
            "url_shorten_project.services.url_service.create_url",
            new_callable=AsyncMock
        ) as mock_create_url
    ):

        mock_generate_id.return_value = 125

        async def save_url(db, url):
            return url

        mock_create_url.side_effect = save_url

        result = await create_short_url(
            db=AsyncMock(),
            original_url="https://www.google.com"
        )

        assert result.id == 125
        assert result.short_code == "21"
        assert result.original_url == "https://www.google.com"