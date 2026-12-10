from setuptools import setup, find_packages
import os
# Toma la versión desde la variable de entorno o usa "0.0.0" por defecto
VERSION = os.environ.get("PACKAGE_VERSION", "0.0.0")

setup(
    name="core.library",
    version=VERSION,
    description='Funciones y notebooks reutilizables para proyectos en Databricks',
    author='',
    author_email='',
    include_package_data=True,
    package_dir={"": "src"},
    packages=find_packages(where="src"),
    install_requires=[
        'pyspark',
        'pandas',
        # otros que necesites
    ]
)