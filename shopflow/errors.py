class CycleError(Exception):
    """Le graphe de taches contient un cycle (un DAG doit etre acyclique)."""


class NonRetryableError(Exception):
    """Erreur permanente : la tache echoue immediatement, sans nouvel essai."""


class TaskTimeout(Exception):
    """La tache a depasse sa duree maximale."""


class DagNotFound(KeyError):
    pass
