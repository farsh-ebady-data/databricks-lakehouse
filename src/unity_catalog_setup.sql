-- Unity Catalog: three-level namespace + least-privilege, group-based grants
CREATE CATALOG IF NOT EXISTS lakehouse;
CREATE SCHEMA  IF NOT EXISTS lakehouse.bronze;
CREATE SCHEMA  IF NOT EXISTS lakehouse.silver;
CREATE SCHEMA  IF NOT EXISTS lakehouse.gold;

-- Engineers write Bronze/Silver; analysts read Gold only
GRANT USE CATALOG, USE SCHEMA ON SCHEMA lakehouse.bronze TO `data-engineers`;
GRANT CREATE TABLE, MODIFY, SELECT ON SCHEMA lakehouse.bronze TO `data-engineers`;
GRANT CREATE TABLE, MODIFY, SELECT ON SCHEMA lakehouse.silver TO `data-engineers`;
GRANT USE CATALOG, USE SCHEMA, SELECT ON SCHEMA lakehouse.gold TO `analysts`;
GRANT USE CATALOG, USE SCHEMA, SELECT ON SCHEMA lakehouse.gold TO `data-engineers`;
