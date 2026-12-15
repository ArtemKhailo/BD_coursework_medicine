"""ODM-модель колекції medicines (Beanie, етап 17).

Клас описує документ MongoDB як Pydantic-модель: типи полів перевіряються під час читання
і запису, а запити будуються з атрибутів класу (MedicineDocument.price <= 100) замість
словників. Схема збігається з тією, яку пише MongoDocumentAdapter, тому обидва адаптери
працюють з тими самими даними.
"""
from __future__ import annotations

from uuid import UUID

from beanie import Document
from pydantic import BaseModel, Field

from app.domain.entities.medicine import Medicine

UNKNOWN_CLASS = "unknown"


class MedicineDocument(Document):
    id: str                                   # _id = medicine_id (рядок UUID)
    medicine_id: str                          # друге поле ключа шардінгу
    source_id: int = 0
    name: str
    therapeutic_class: str                    # перше поле ключа шардінгу
    chemical_class: str | None = None
    action_class: str | None = None
    is_habit_forming: bool = False
    is_prescription: bool = False
    manufacturer: str = ""
    price: float
    in_stock: bool = True
    uses: list[str] = Field(default_factory=list)
    side_effects: list[str] = Field(default_factory=list)
    substitutes: list[str] = Field(default_factory=list)
    version: int = 0                          # оптимістичне блокування

    class Settings:
        name = "medicines"
        # Індекси й шардінг створює MongoDocumentAdapter (ensure_indexes, ensure_sharding):
        # Beanie не має API для shardCollection, тому адміністрування лишається на драйвері.

    # --- мапінг між ODM-моделлю і доменною сутністю ---
    @classmethod
    def from_entity(cls, medicine: Medicine) -> MedicineDocument:
        key = str(medicine.medicine_id)
        return cls(
            id=key,
            medicine_id=key,
            source_id=medicine.source_id,
            name=medicine.name,
            therapeutic_class=(medicine.therapeutic_class or "").strip() or UNKNOWN_CLASS,
            chemical_class=medicine.chemical_class,
            action_class=medicine.action_class,
            is_habit_forming=medicine.is_habit_forming,
            is_prescription=medicine.is_prescription,
            manufacturer=medicine.manufacturer,
            price=float(medicine.price),
            in_stock=medicine.in_stock,
            uses=list(medicine.uses),
            side_effects=list(medicine.side_effects),
            substitutes=list(medicine.substitutes),
            version=int(medicine.version),
        )

    def to_entity(self) -> Medicine:
        return Medicine(
            medicine_id=UUID(self.medicine_id),
            source_id=self.source_id,
            name=self.name,
            therapeutic_class=self.therapeutic_class,
            is_habit_forming=self.is_habit_forming,
            is_prescription=self.is_prescription,
            manufacturer=self.manufacturer,
            price=self.price,
            chemical_class=self.chemical_class,
            action_class=self.action_class,
            uses=list(self.uses),
            side_effects=list(self.side_effects),
            substitutes=list(self.substitutes),
            in_stock=self.in_stock,
            version=int(self.version or 0),
        )


class CountRow(BaseModel):
    """Типізований рядок результату агрегації {_id: значення, count: кількість}."""
    id: str | None = Field(default=None, alias="_id")
    count: int
