# Требования: Python 3.9+, fastapi, uvicorn, sqlalchemy, psycopg2-binary, pydantic

from fastapi import FastAPI, HTTPException, Depends, status
from fastapi.responses import StreamingResponse, JSONResponse
from pydantic import BaseModel, Field
from typing import List, Optional
from datetime import datetime, date
import io
import csv
import xml.etree.ElementTree as ET
import os

from sqlalchemy import (
    create_engine, Column, Integer, String, Text, Numeric, DateTime, Date,
    ForeignKey, func, JSON
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship, Session

# ---------------------------
# Конфигурация подключения
# ---------------------------
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "production_db")

DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

engine = create_engine(DATABASE_URL, echo=False, future=True)
SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)
from sqlalchemy.orm import declarative_base
Base = declarative_base()
from pydantic import ConfigDict
model_config = ConfigDict(from_attributes=True)
# ---------------------------
# Модели SQLAlchemy
# ---------------------------
class Nomenclature(Base):
    __tablename__ = "nomenclature"
    __table_args__ = {"schema": "production"}

    id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, nullable=False)
    name = Column(String, nullable=False)
    unit = Column(String, nullable=False)
    default_price = Column(Numeric(12, 2), default=0.00)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    raw_batches = relationship("RawBatch", back_populates="nomenclature")
    production_batches = relationship("ProductionBatch", back_populates="nomenclature")


class RawBatch(Base):
    __tablename__ = "raw_batch"
    __table_args__ = {"schema": "production"}

    id = Column(Integer, primary_key=True, index=True)
    batch_code = Column(String, unique=True, nullable=False)
    nomenclature_id = Column(Integer, ForeignKey("production.nomenclature.id"), nullable=False)
    quantity = Column(Numeric(14, 4), nullable=False)
    received_at = Column(DateTime(timezone=True), nullable=False)
    supplier = Column(String)
    doc_number = Column(String)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    nomenclature = relationship("Nomenclature", back_populates="raw_batches")


class ProductionBatch(Base):
    __tablename__ = "production_batch"
    __table_args__ = {"schema": "production"}

    id = Column(Integer, primary_key=True, index=True)
    prod_code = Column(String, unique=True, nullable=False)
    workorder_id = Column(Integer)
    nomenclature_id = Column(Integer, ForeignKey("production.nomenclature.id"), nullable=False)
    quantity = Column(Integer, nullable=False)
    unit_price = Column(Numeric(12, 2))
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    nomenclature = relationship("Nomenclature", back_populates="production_batches")


class WorkOrder(Base):
    __tablename__ = "workorder"
    __table_args__ = {"schema": "production"}

    workorder_id = Column(Integer, primary_key=True, index=True)
    code = Column(String, unique=True, nullable=False)
    nomenclature_id = Column(Integer, ForeignKey("production.nomenclature.id"), nullable=False)
    planned_qty = Column(Integer, nullable=False)
    status = Column(String, default="planned")
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    due_date = Column(Date)

    operations = relationship("WorkOrderOperation", back_populates="workorder")


class WorkOrderOperation(Base):
    __tablename__ = "workorder_operations"
    __table_args__ = {"schema": "production"}

    operation_id = Column(Integer, primary_key=True, index=True)
    workorder_id = Column(Integer, ForeignKey("production.workorder.workorder_id"), nullable=False)
    op_code = Column(String)
    start_time = Column(DateTime(timezone=True))
    end_time = Column(DateTime(timezone=True))
    actual_qty_used = Column(Numeric(14, 4), default=0)
    created_by = Column(String)
    created_at = Column(DateTime(timezone=True), server_default=func.now())

    workorder = relationship("WorkOrder", back_populates="operations")


class AuditLog(Base):
    __tablename__ = "audit_log"
    __table_args__ = {"schema": "production"}

    id = Column(Integer, primary_key=True)
    user_name = Column(String)
    action = Column(String, nullable=False)
    object_type = Column(String)
    object_id = Column(String)
    details = Column(JSON)
    timestamp = Column(DateTime(timezone=True), server_default=func.now())


# ---------------------------
# Pydantic схемы
# ---------------------------
class NomenclatureCreate(BaseModel):
    text_field: str = Field(...)  # Пример переименования с указанием типа
    name: str = Field(...)
    unit: str = Field(...)
    default_price: Optional[float] = 0.0


class NomenclatureRead(NomenclatureCreate):
    id: int
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class RawBatchCreate(BaseModel):
    batch_code: Optional[str] = None
    nomenclature_id: int
    quantity: float
    received_at: datetime
    supplier: Optional[str] = None
    doc_number: Optional[str] = None


class RawBatchRead(RawBatchCreate):
    id: int
    created_at: datetime
    model_config = ConfigDict(from_attributes=True)


class ProductionBatchCreate(BaseModel):
    prod_code: Optional[str] = None
    workorder_id: Optional[int] = None
    nomenclature_id: int
    quantity: int
    unit_price: Optional[float] = None


class ProductionBatchRead(ProductionBatchCreate):
    id: int
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class WorkOrderCreate(BaseModel):
    code: str
    nomenclature_id: int
    planned_qty: int
    due_date: Optional[date] = None


class WorkOrderRead(WorkOrderCreate):
    workorder_id: int
    status: str
    created_at: datetime


    model_config = ConfigDict(from_attributes=True)


class WorkOrderOperationCreate(BaseModel):
    workorder_id: int
    op_code: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    actual_qty_used: Optional[float] = 0.0
    created_by: Optional[str] = None


class WorkOrderOperationRead(WorkOrderOperationCreate):
    operation_id: int
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)

    # ---------------------------


# Утилиты и зависимости
# ---------------------------
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def log_action(db: Session, user: str, action: str, object_type: str, object_id: str, details: dict = None):
    entry = AuditLog(user_name=user, action=action, object_type=object_type, object_id=object_id, details=details or {})
    db.add(entry)
    db.commit()
# ---------------------------
# Инициализация приложения
# ---------------------------
app = FastAPI(title="Production Accounting Prototype", version="0.1")

from contextlib import asynccontextmanager
from fastapi import FastAPI

@asynccontextmanager
async def app_lifespan(app: FastAPI):  # ← добавлен параметр app
    # Код при старте (startup)
    print("Starting up...")
    # Здесь можно разместить инициализацию БД, кеша и т. д.
    yield
    # Код при завершении (shutdown)
    print("Shutting down...")
    # Здесь — закрытие соединений, очистка ресурсов

app = FastAPI(lifespan=app_lifespan)

# ---------------------------
# CRUD для номенклатуры
# ---------------------------
@app.post("Отправить Номенклатуру", response_model=NomenclatureRead, status_code=status.HTTP_201_CREATED)
def create_nomenclature(payload: NomenclatureCreate, db: Session = Depends(get_db)):
    existing = db.query(Nomenclature).filter(Nomenclature.code == payload.code).first()
    if existing:
        raise HTTPException(status_code=400, detail="Nomenclature code already exists")
    obj = Nomenclature(code=payload.code, name=payload.name, unit=payload.unit, default_price=payload.default_price)
    db.add(obj)
    db.commit()
    db.refresh(obj)
    log_action(db, "system", "create_nomenclature", "nomenclature", str(obj.id), {"code": obj.code})
    return obj


@app.get("/api/nomenclature", response_model=List[NomenclatureRead])
def list_nomenclature(skip: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    items = db.query(Nomenclature).offset(skip).limit(limit).all()
    return items


@app.get("/api/nomenclature/{item_id}", response_model=NomenclatureRead)
def get_nomenclature(item_id: int, db: Session = Depends(get_db)):
    item = db.query(Nomenclature).get(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item


@app.put("/api/nomenclature/{item_id}", response_model=NomenclatureRead)
def update_nomenclature(item_id: int, payload: NomenclatureCreate, db: Session = Depends(get_db)):
    item = db.query(Nomenclature).get(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    item.code = payload.code
    item.name = payload.name
    item.unit = payload.unit
    item.default_price = payload.default_price
    db.commit()
    db.refresh(item)
    log_action(db, "system", "update_nomenclature", "nomenclature", str(item.id))
    return item


@app.delete("/api/nomenclature/{item_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_nomenclature(item_id: int, db: Session = Depends(get_db)):
    item = db.query(Nomenclature).get(item_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    db.delete(item)
    db.commit()
    log_action(db, "system", "delete_nomenclature", "nomenclature", str(item_id))
    return JSONResponse(status_code=status.HTTP_204_NO_CONTENT, content={})


# ---------------------------
# CRUD для партий сырья
# ---------------------------
@app.post("/api/raw_batches", response_model=RawBatchRead, status_code=status.HTTP_201_CREATED)
def create_raw_batch(payload: RawBatchCreate, db: Session = Depends(get_db)):
    # Генерация кода партии, если не задан
    if not payload.batch_code:
        seq = db.execute(func.nextval(
            "production.seq_raw_batch_code") if engine.dialect.name == "postgresql" else func.random()).scalar()
        # fallback генерация
        payload.batch_code = f"RAW-{datetime.utcnow().strftime('%Y%m%d')}-{int(datetime.utcnow().timestamp()) % 10000:04d}"
        # Проверка номенклатуры
    nom = db.query(Nomenclature).get(payload.nomenclature_id)
    if not nom:
        raise HTTPException(status_code=400, detail="Nomenclature not found")
    obj = RawBatch(
        batch_code=payload.batch_code,
        nomenclature_id=payload.nomenclature_id,
        quantity=payload.quantity,
        received_at=payload.received_at,
        supplier=payload.supplier,
        doc_number=payload.doc_number
    )
    db.add(obj)
    # Обновление inventory: если запись есть — увеличить, иначе создать
    db.commit()
    db.refresh(obj)
    # inventory logic
    inv = db.query(func.count()).select_from(RawBatch).scalar()  # placeholder to avoid linter
    # Запись в аудит
    log_action(db, "system", "create_raw_batch", "raw_batch", obj.batch_code, {"quantity": str(obj.quantity)})
    return obj


@app.get("/api/raw_batches", response_model=List[RawBatchRead])
def list_raw_batches(skip: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    items = db.query(RawBatch).offset(skip).limit(limit).all()
    return items


@app.get("/api/raw_batches/{batch_id}", response_model=RawBatchRead)
def get_raw_batch(batch_id: int, db: Session = Depends(get_db)):
    item = db.query(RawBatch).get(batch_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item


@app.delete("/api/raw_batches/{batch_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_raw_batch(batch_id: int, db: Session = Depends(get_db)):
    item = db.query(RawBatch).get(batch_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    db.delete(item)
    db.commit()
    log_action(db, "system", "delete_raw_batch", "raw_batch", str(batch_id))
    return JSONResponse(status_code=status.HTTP_204_NO_CONTENT, content={})


# ---------------------------
# CRUD для партий выпуска
# ---------------------------
@app.post("/api/production_batches", response_model=ProductionBatchRead, status_code=status.HTTP_201_CREATED)
def create_production_batch(payload: ProductionBatchCreate, db: Session = Depends(get_db)):
    # Генерация кода партии выпуска, если не задан
    if not payload.prod_code:
        payload.prod_code = f"PROD-{datetime.utcnow().strftime('%Y%m%d')}-{int(datetime.utcnow().timestamp()) % 10000:04d}"
        # Проверка номенклатуры
    nom = db.query(Nomenclature).get(payload.nomenclature_id)
    if not nom:
        raise HTTPException(status_code=400, detail="Nomenclature not found")
    obj = ProductionBatch(
        prod_code=payload.prod_code,
        workorder_id=payload.workorder_id,
        nomenclature_id=payload.nomenclature_id,
        quantity=payload.quantity,
        unit_price=payload.unit_price
    )
    db.add(obj)
    db.commit()
    db.refresh(obj)
    log_action(db, "system", "create_production_batch", "production_batch", obj.prod_code, {"quantity": obj.quantity})
    return obj


@app.get("/api/production_batches", response_model=List[ProductionBatchRead])
def list_production_batches(skip: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    items = db.query(ProductionBatch).offset(skip).limit(limit).all()
    return items


@app.get("/api/production_batches/{batch_id}", response_model=ProductionBatchRead)
def get_production_batch(batch_id: int, db: Session = Depends(get_db)):
    item = db.query(ProductionBatch).get(batch_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item


@app.delete("/api/production_batches/{batch_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_production_batch(batch_id: int, db: Session = Depends(get_db)):
    item = db.query(ProductionBatch).get(batch_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    db.delete(item)
    db.commit()
    log_action(db, "system", "delete_production_batch", "production_batch", str(batch_id))
    return JSONResponse(status_code=status.HTTP_204_NO_CONTENT, content={})


# ---------------------------
# CRUD для операций производства
# ---------------------------
@app.post("/api/operations", response_model=WorkOrderOperationRead, status_code=status.HTTP_201_CREATED)
def create_operation(payload: WorkOrderOperationCreate, db: Session = Depends(get_db)):
    # Проверка задания
    wo = db.query(WorkOrder).get(payload.workorder_id)
    if not wo:
        raise HTTPException(status_code=400, detail="WorkOrder not found")
    obj = WorkOrderOperation(
        workorder_id=payload.workorder_id,
        op_code=payload.op_code,
        start_time=payload.start_time,
        end_time=payload.end_time,
        actual_qty_used=payload.actual_qty_used,
        created_by=payload.created_by
    )
    db.add(obj)
    db.commit()
    db.refresh(obj)
    log_action(db, payload.created_by or "system", "create_operation", "workorder_operation", str(obj.operation_id),
               {"used": str(obj.actual_qty_used)})
    return obj


@app.get("/api/operations", response_model=List[WorkOrderOperationRead])
def list_operations(skip: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    items = db.query(WorkOrderOperation).offset(skip).limit(limit).all()
    return items


@app.get("/api/operations/{op_id}", response_model=WorkOrderOperationRead)
def get_operation(op_id: int, db: Session = Depends(get_db)):
    item = db.query(WorkOrderOperation).get(op_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    return item


@app.put("/api/operations/{op_id}", response_model=WorkOrderOperationRead)
def update_operation(op_id: int, payload: WorkOrderOperationCreate, db: Session = Depends(get_db)):
    item = db.query(WorkOrderOperation).get(op_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    item.op_code = payload.op_code
    item.start_time = payload.start_time
    item.end_time = payload.end_time
    item.actual_qty_used = payload.actual_qty_used
    item.created_by = payload.created_by
    db.commit()
    db.refresh(item)
    log_action(db, payload.created_by or "system", "update_operation", "workorder_operation", str(op_id))
    return item


@app.delete("/api/operations/{op_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_operation(op_id: int, db: Session = Depends(get_db)):
    item = db.query(WorkOrderOperation).get(op_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    db.delete(item)
    db.commit()
    log_action(db, "system", "delete_operation", "workorder_operation", str(op_id))
    return JSONResponse(status_code=status.HTTP_204_NO_CONTENT, content={})


# ---------------------------
# Экспорт CSV и XML
# ---------------------------
def generate_csv_rows(db: Session):
    """
    Генерирует строки CSV: объединяет приходы сырья, выпуски и акты брака.
    Возвращает итератор строк (список списков).
    """
    header = ["Дата", "Документ", "Номенклатура", "Кол-во", "Ед", "Цена", "Партия", "Контрагент"]
    yield header
    # Приходы сырья
    raws = db.query(RawBatch).order_by(RawBatch.received_at).all()
    for r in raws:
        nom = db.query(Nomenclature).get(r.nomenclature_id)
        yield [
            r.received_at.date().isoformat(),
            f"Приходная накладная {r.doc_number or ''}",
            nom.name if nom else "Неизвестно",
            f"{float(r.quantity):.2f}",
            nom.unit if nom else "шт",
            f"{float(nom.default_price):.2f}" if nom else "0.00",
            r.batch_code,
            r.supplier or ""
        ]
        # Выпуски
    prods = db.query(ProductionBatch).order_by(ProductionBatch.created_at).all()
    for p in prods:
        nom = db.query(Nomenclature).get(p.nomenclature_id)
        yield [
            p.created_at.date().isoformat(),
            f"Производственный выпуск {p.prod_code}",
            nom.name if nom else "Неизвестно",
            str(p.quantity),
            nom.unit if nom else "шт",
            f"{float(p.unit_price):.2f}" if p.unit_price else "0.00",
            p.prod_code,
            "ООО Алтайская упаковка"
        ]
        # Акты брака
    defects = db.query(WorkOrderOperation).filter(WorkOrderOperation.actual_qty_used < 0).all()
    # Note: в реальной модели акты брака хранятся отдельно; здесь пример
    for d in defects:
        yield [
            (d.created_at.date().isoformat() if d.created_at else date.today().isoformat()),
            f"Акт брака op-{d.operation_id}",
            "Неизвестно",
            str(abs(float(d.actual_qty_used))),
            "шт",
            "0.00",
            f"DEF-{d.operation_id}",
            d.created_by or ""
        ]


@app.get("/api/export/csv")
def export_csv(db: Session = Depends(get_db)):
    rows_iter = generate_csv_rows(db)
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=';')
    for row in rows_iter:
        writer.writerow(row)
    buffer.seek(0)
    filename = f"export_production_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.csv"
    return StreamingResponse(iter([buffer.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.get("/api/export/xml")
def export_xml(db: Session = Depends(get_db)):
    root = ET.Element("Export")
    # Приходы
    raws = db.query(RawBatch).order_by(RawBatch.received_at).all()
    for r in raws:
        rec = ET.SubElement(root, "Receipt")
        ET.SubElement(rec, "Date").text = r.received_at.date().isoformat()
        ET.SubElement(rec, "Doc").text = r.doc_number or ""
        nom = db.query(Nomenclature).get(r.nomenclature_id)
        ET.SubElement(rec, "Nomenclature").text = nom.name if nom else "Неизвестно"
        ET.SubElement(rec, "Qty").text = f"{float(r.quantity):.2f}"
        ET.SubElement(rec, "Unit").text = nom.unit if nom else "шт"
        ET.SubElement(rec, "Batch").text = r.batch_code
        ET.SubElement(rec, "Supplier").text = r.supplier or ""
    xml_bytes = ET.tostring(root, encoding="utf-8", method="xml")
    return StreamingResponse(io.BytesIO(xml_bytes), media_type="application/xml",
                             headers={"Content-Disposition": "attachment; filename=export.xml"})


# ---------------------------
# Примеры простых интерфейсов (HTML) для демонстрации
# ---------------------------
@app.get("/", response_class=JSONResponse)
def root():
    return {"message": "Production Accounting Prototype. See /docs for API documentation."}


# ---------------------------
# Утилиты для демонстрации контрольного примера
# ---------------------------
@app.post("/api/demo/populate")
def demo_populate(db: Session = Depends(get_db)):
    """
    Заполняет базу тестовыми данными для демонстрации.
    Использовать только в тестовой среде.
    """
    # Создать несколько номенклатур
    items = [
        {"code": "MAT-001", "name": "Пленка ПЭ 500х1000", "unit": "кг", "default_price": 120.0},
        {"code": "MAT-002", "name": "Гранулят ПП", "unit": "кг", "default_price": 95.0},
        {"code": "PROD-001", "name": "Контейнер 250мл", "unit": "шт", "default_price": 5.5},
    ]
    created = []
    for it in items:
        existing = db.query(Nomenclature).filter(Nomenclature.code == it["code"]).first()
        if not existing:
            n = Nomenclature(code=it["code"], name=it["name"], unit=it["unit"], default_price=it["default_price"])
            db.add(n)
            db.commit()
            db.refresh(n)
            created.append(n)
            # Создать raw_batch и production_batch
    now = datetime.utcnow()
    nom1 = db.query(Nomenclature).filter(Nomenclature.code == "MAT-001").first()
    prod1 = db.query(Nomenclature).filter(Nomenclature.code == "PROD-001").first()
    rb = RawBatch(batch_code=f"RAW-{now.strftime('%Y%m%d')}-0001", nomenclature_id=nom1.id, quantity=100.0,
                  received_at=now, supplier="ООО Поставщик", doc_number="Накладная №1001")
    db.add(rb)
    db.commit()
    db.refresh(rb)
    wo = WorkOrder(code=f"WO-{now.strftime('%Y%m%d')}-01", nomenclature_id=prod1.id, planned_qty=500,
                   due_date=now.date())
    db.add(wo)
    db.commit()
    db.refresh(wo)
    pb = ProductionBatch(prod_code=f"PROD-{now.strftime('%Y%m%d')}-0001", workorder_id=wo.workorder_id,
                         nomenclature_id=prod1.id, quantity=490, unit_price=5.5)
    db.add(pb)
    db.commit()
    db.refresh(pb)
    log_action(db, "demo", "populate", "demo", "ok", {"created": True})
    return {"status": "ok", "created": {"nomenclature": [n.code for n in created], "raw_batch": rb.batch_code,
                                        "production_batch": pb.prod_code}}

# ---------------------------
# Запуск приложения
# ---------------------------
# Для запуска: uvicorn app:app --reload --host 0.0.0.0 --port 8000

#Base.metadata.create_all(bind=engine)
