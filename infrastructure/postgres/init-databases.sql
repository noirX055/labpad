-- ============================================================================
-- Автоматическое создание изолированных логических баз данных (Database-per-Service)
-- Выполняется контейнером postgres:16-alpine при первом старте (/docker-entrypoint-initdb.d/)
-- ============================================================================

CREATE DATABASE auth_db;
CREATE DATABASE user_db;
CREATE DATABASE catalog_db;
CREATE DATABASE inventory_db;
CREATE DATABASE pricing_db;
CREATE DATABASE order_db;
CREATE DATABASE payment_db;
CREATE DATABASE delivery_db;
CREATE DATABASE review_db;
CREATE DATABASE notification_db;
CREATE DATABASE ai_assistant_db;

-- Выдача полных прав пользователю postgres на каждую изолированную БД
GRANT ALL PRIVILEGES ON DATABASE auth_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE user_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE catalog_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE inventory_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE pricing_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE order_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE payment_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE delivery_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE review_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE notification_db TO postgres;
GRANT ALL PRIVILEGES ON DATABASE ai_assistant_db TO postgres;
