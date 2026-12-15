"""Доменні винятки. Не залежать від жодного іншого шару."""


class DomainError(Exception):
    """Базовий виняток доменного шару."""


class MedicineNotFoundError(DomainError):
    """Препарат з указаним medicine_id не знайдено."""


class MedicineAlreadyExistsError(DomainError):
    """Препарат з таким medicine_id уже існує (повторне створення)."""


class ConcurrentModificationError(DomainError):
    """Документ змінив інший користувач: версія не збігається з очікуваною (OCC)."""

    def __init__(self, medicine_id: str, expected: int, current: int) -> None:
        super().__init__(f"{medicine_id}: очікувалась версія {expected}, у базі {current}")
        self.expected = expected
        self.current = current


class ValidationError(DomainError):
    """Документ не пройшов валідацію (DocumentValidator)."""

    def __init__(self, errors: list[str]) -> None:
        super().__init__("; ".join(errors))
        self.errors = errors


class SearchUnavailableError(DomainError):
    """Пошуковий індекс недоступний або не відповів вчасно."""
