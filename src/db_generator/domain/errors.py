"""Errores del dominio."""


class DomainError(Exception):
    """Base de los errores de negocio de la generación de archivos."""


class InvalidDefinitionError(DomainError):
    """La definición del archivo (campos, layout, consulta, ruta) no es válida."""


class InvalidValueError(DomainError):
    """Un valor de un registro no cabe en el campo que le corresponde."""


class FileOutOfSyncError(DomainError):
    """El archivo del día no es el que dejó la última pasada, y agregarle líneas lo dañaría."""
