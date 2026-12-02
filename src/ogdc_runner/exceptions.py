from __future__ import annotations


class OgdcRunnerException(Exception):
    """Base exception for `ogdc-runner`."""

    pass


class OgdcDataAlreadyPublished(OgdcRunnerException):
    """Exception that is raised when data for a recipe have already been published."""

    pass


class OgdcWorkflowExecutionError(OgdcRunnerException):
    """Exception for unexpected failures resulting from argo workflow executions."""

    pass


class OgdcInvalidRecipeDir(OgdcRunnerException):
    """Exception that is raised when recipe directory is not available/valid."""

    pass


class OgdcInvalidRecipeConfig(OgdcRunnerException):
    """Exception raised if invalid OGDC recipe configuration is encountered."""

    pass


class OgdcServiceApiError(OgdcRunnerException):
    """Exception raised when interacting with the OGDC Service API."""

    pass


class OgdcMissingEnvvar(OgdcRunnerException):
    """Exception raised when an expected environment variable is unset."""

    pass


class OgdcUserAlreadyExists(OgdcRunnerException):
    """Exception raised when an OGDC user with the given username is already created."""

    pass


class OgdcOutputDataRetrievalError(OgdcRunnerException):
    """Exception raised when something goes wrong with retrieval of otuput data."""

    pass


class OgdcDataOneError(OgdcRunnerException):
    """Exception raised when DataONE operations fail."""

    pass


class OgdcInvalidStorageLink(OgdcRunnerException):
    """Exception raised when a signed `/storage` link is malformed or forged."""

    pass


class OgdcStorageLinkExpired(OgdcRunnerException):
    """Exception raised when a correctly signed `/storage` link has expired."""

    pass


class OgdcOrderError(OgdcRunnerException):
    """Exception raised when there is a problem with an order."""

    pass


class OgdcOrderNotFound(OgdcOrderError):
    """Exception raised when a specified order is not found."""

    pass


class OgdcRecipeStagingError(OgdcRunnerException):
    """Exception raised when a recipe cannot be staged from its location."""

    pass
