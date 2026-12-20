"""Errores de la simulación de pagos."""


class SimulationError(Exception):
    """Base de los errores del simulador."""


class InvalidCreditConfigError(SimulationError):
    """La configuración de abono del servicio no sirve para su modo."""


class InvalidCommissionError(SimulationError):
    """La comisión configurada no es válida."""


class InvalidPaymentError(SimulationError):
    """Las deudas o el canal no permiten crear el pago."""


class InvalidCatalogRequestError(SimulationError):
    """El pedido de generación del catálogo excede lo que el simulador puede producir."""


class ForeignCatalogError(SimulationError):
    """El origen ya tiene empresas que el simulador no creó: no se debe escribir ahí."""


class NoPayableServicesError(SimulationError):
    """El catálogo no tiene ningún servicio que se pueda pagar."""


class EventDeliveryError(SimulationError):
    """Algún evento no llegó a su destino."""


class InvalidSecretsError(SimulationError):
    """El archivo con la sal y la clave del hash de cuentas no es válido."""
