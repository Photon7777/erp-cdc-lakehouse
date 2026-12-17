-- Intended access model for the erp catalog (Unity Catalog).
--   erp_analysts:  read Gold only.
--   erp_engineers: build and operate everything.
-- The groups are account-level identities; create them first (account console or SCIM), then run this file.
-- Free Edition note: see README, "Free Edition limits".

GRANT USE CATALOG ON CATALOG erp TO `erp_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA erp.gold TO `erp_analysts`;

GRANT ALL PRIVILEGES ON CATALOG erp TO `erp_engineers`;

-- Customer names are visible only to engineers. Apply the mask where names leave the pipeline, e.g. a Gold table
-- with a name column: ALTER TABLE erp.gold.<table> ALTER COLUMN name SET MASK erp.ops.mask_customer_name;
CREATE OR REPLACE FUNCTION erp.ops.mask_customer_name(name STRING)
RETURN CASE WHEN is_account_group_member('erp_engineers') THEN name ELSE '***' END;

-- Check what is granted:
SHOW GRANTS ON SCHEMA erp.gold;
