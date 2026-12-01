"""
selfheal — AI self-healing decorator for any Python data pipeline.

Quick start::

    from selfheal import healed

    @healed(pipeline="my_etl")
    def run():
        # your pipeline code here
        ...

    run()  # if it fails, selfheal classifies, fixes, and retries automatically
"""
from selfheal.decorator import healed

__all__ = ["healed"]
__version__ = "0.3.5"
__author__  = "Sahil Deol"
