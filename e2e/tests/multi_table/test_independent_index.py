"""Test multiple table independent indexing."""

import pytest

from lib.wait import wait_until_gte

pytestmark = pytest.mark.multi_table


class TestIndependentIndex:
    """Test that multiple tables have independent indexes."""

    def test_no_cross_contamination(self, mysql, mygramdb, seed_data):
        """Data in one table should not appear in another table's index."""
        # Insert unique content into articles
        article_marker = "article_only_unique_marker"
        mysql.insert_rows(
            "articles",
            [
                {
                    "title": "Article Only",
                    "content": f"Content with {article_marker}",
                    "status": 1,
                    "category": "tech",
                    "enabled": 1,
                }
            ],
        )

        wait_until_gte(
            lambda: mygramdb.count("testdb.articles", article_marker),
            minimum=1,
            timeout=10,
            interval=0.5,
            description="article data",
        )

        # Search in products should NOT find article-only content
        # (if products table is indexed)
        product_count = mygramdb.count("testdb.products", article_marker)
        assert product_count == 0, f"Article content found in products index: {product_count}"

    def test_independent_counts(self, mysql, mygramdb, seed_data):
        """Each table counts only its own rows."""
        marker = "independent_count_marker"
        article = {
            "title": "Count",
            "content": marker,
            "status": 1,
            "category": "tech",
            "enabled": 1,
        }
        product = {
            "name": "Count",
            "description": marker,
            "status": 1,
            "category": "tech",
            "enabled": 1,
        }
        mysql.insert_rows("articles", [article, article])
        mysql.insert_rows("products", [product])

        for table, expected in (("testdb.articles", 2), ("testdb.products", 1)):
            wait_until_gte(
                lambda table=table: mygramdb.count(table, marker),
                minimum=expected,
                timeout=10,
                interval=0.5,
                description=f"{table} rows",
            )
            assert mygramdb.count(table, marker) == expected
