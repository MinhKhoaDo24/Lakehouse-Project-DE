-- Create roles
CREATE ROLE admin WITH LOGIN SUPERUSER PASSWORD 'admin';
CREATE ROLE polaris WITH LOGIN PASSWORD 'polaris';
CREATE ROLE airflow WITH LOGIN PASSWORD 'airflow';

-- Create databases with corresponding owners
CREATE DATABASE polaris OWNER polaris;
CREATE DATABASE airflow OWNER airflow;

-- Configure Polaris database
\connect polaris
ALTER SCHEMA public OWNER TO polaris;

-- Configure Airflow database
\connect airflow
ALTER SCHEMA public OWNER TO airflow;

ALTER ROLE airflow WITH LOGIN PASSWORD 'airflow';
ALTER ROLE polaris WITH LOGIN PASSWORD 'polaris';
