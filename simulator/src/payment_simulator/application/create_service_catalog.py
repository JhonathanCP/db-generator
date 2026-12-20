"""Caso de uso: crear el catálogo de empresas ficticias si todavía no existe."""

from dataclasses import dataclass

from payment_simulator.application.ports import ServiceCatalogRepository
from payment_simulator.application.service_catalog_generator import ServiceCatalogGenerator


@dataclass(frozen=True)
class CatalogCreationResult:
    created: bool
    companies: int


class CreateServiceCatalog:
    def __init__(
        self, repository: ServiceCatalogRepository, generator: ServiceCatalogGenerator
    ) -> None:
        self._repository = repository
        self._generator = generator

    def execute(self, companies: int, seed: int) -> CatalogCreationResult:
        """Un catálogo existente no se toca: conserva los interruptores que el usuario cambió."""
        if not self._repository.is_empty():
            existing = self._repository.load()
            existing.require_only_fictitious_companies()
            return CatalogCreationResult(created=False, companies=len(existing.companies))
        catalog = self._generator.generate(companies, seed)
        self._repository.save(catalog)
        return CatalogCreationResult(created=True, companies=len(catalog.companies))
