"""ODM-шар MongoDB на Beanie (етап 17).

Пакет не імпортується з app.infrastructure.persistence: застосунок завантажує його лише тоді,
коли в config.yaml вибрано mongo.repository: odm, тож без встановленого beanie решта коду
працює як раніше.
"""
from app.infrastructure.persistence.odm.beanie_document_adapter import BeanieDocumentAdapter
from app.infrastructure.persistence.odm.medicine_document import CountRow, MedicineDocument

__all__ = ["BeanieDocumentAdapter", "CountRow", "MedicineDocument"]
