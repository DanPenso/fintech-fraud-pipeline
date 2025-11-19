import uuid
from sqlalchemy import create_engine, Column, String, Numeric, DateTime
from sqlalchemy.orm import declarative_base
from sqlalchemy.sql import func

# CONFIGURATION
# We use localhost:5433 because we mapped that port in docker-compose.yml
DATABASE_URL = "postgresql://ledger_admin:ledger_admin_password@127.0.0.1:5433/financial_ledger"

Base = declarative_base()

# DEFINING THE TABLE
class SuspiciousTransaction(Base):
    __tablename__ = 'suspicious_transactions'

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    account_id = Column(String, index=True)
    amount = Column(Numeric(10, 2))  # Handles currency accurately
    currency = Column(String)
    reason = Column(String)
    timestamp = Column(DateTime(timezone=True), server_default=func.now())

def init_db():
    print(f"Connecting to database at port 5433...")
    try:
        engine = create_engine(DATABASE_URL)
        # This line actually creates the table in the database
        Base.metadata.create_all(engine)
        print("✅ Success! Table 'suspicious_transactions' created.")
    except Exception as e:
        print(f"❌ Error connecting to database: {e}")
        print("Make sure your Docker container is running (docker compose up -d)")

if __name__ == "__main__":
    init_db()