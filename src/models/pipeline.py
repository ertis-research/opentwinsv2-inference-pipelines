from sqlalchemy import Column, Integer, String, Text
from src.database import Base

class Pipeline(Base):
    __tablename__ = "automations"  # kept from the old name: renaming it would hide existing rows

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    cron_expression = Column(String)
    status = Column(String, default="active")
    source_things = Column(Text) # JSON string
    ml_model = Column(String)
    target_events = Column(Text) # JSON string
    static_inputs = Column(Text, nullable=True) # JSON string; NULL (rows made before this column) means {}
