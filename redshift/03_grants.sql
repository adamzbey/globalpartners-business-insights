-- Let the two AWS roles use the gold schema. scripts/04 fills in the role names and runs this.
-- (The Data API signs these roles in as "IAMR:<role name>", so the users are created up front.)
CREATE USER "IAMR:REPLACE_WITH_GlueRoleName" PASSWORD DISABLE;
GRANT USAGE ON SCHEMA gold TO "IAMR:REPLACE_WITH_GlueRoleName";
GRANT ALL ON ALL TABLES IN SCHEMA gold TO "IAMR:REPLACE_WITH_GlueRoleName";
CREATE USER "IAMR:REPLACE_WITH_DashboardRoleName" PASSWORD DISABLE;
GRANT USAGE ON SCHEMA gold TO "IAMR:REPLACE_WITH_DashboardRoleName";
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO "IAMR:REPLACE_WITH_DashboardRoleName";
