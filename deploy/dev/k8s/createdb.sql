-- Tests create one database each, so the owner role needs CREATEDB.
-- deploy/dev/initdb.sql (mounted alongside this file) creates the API and
-- engine roles the migrations expect.
ALTER ROLE daimyo CREATEDB;
