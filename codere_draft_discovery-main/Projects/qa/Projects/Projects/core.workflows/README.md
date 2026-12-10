
# 🧱 Proyecto CORE.WORKFLOWS  

## 📚 Índice  
 - [📌Descripción General](#descripcion-general)
 - [🔄 ¿Cómo hacer cambios?](#como_hacer_cambios)
 - [🛑 Importante](#importante)
 - [✅ Cómo prevenir errores ](#prevenir_errores)
 - [🧪 Añadir nuevos workflows paso a paso desde local ](#nuevos_workflows)
   - [🛠 Step 1 ](#step1)
   - [🛠 Step 2 ](#step2)
   - [🛠 Step 3 ](#step3)
   - [🛠 Step 4 ](#step4)
 - [🚀 Despliegue automático ](#despliegue_automatico)
 - [🌿 Uso de Git y ramas](#uso-de-git-y-ramas)
 - [✅ Buenas prácticas adicionales](#buenas-practicas-adicionales)

---
<a id="descripcion-general"></a>
## 📌 Descripción General
📝 Repositorio que centraliza la definición y despliegue de workflows (jobs) de Databricks para distintos dominios funcionales de Codere, utilizando Databricks Asset Bundles (DAB) como base para el control de infraestructura como código.

CORE.WORKFLOWS/  
├── **environments/**   
│   ├── `dev/`  
│   │   ├── databricks.yml  
│   │   └── clusters.yml  
│   └── `prod/`  
│       ├── databricks.yml  
│       └── clusters.yml  
├── **workflows/**  
│   ├── `bgt/`  
|   ├── `madrid`  
│   │   ├── wf_raw_*.yml  
│   │   ├── wf_stnd_*.yml  
│   │   └── wf_main_*.yml  
│   ├── `codereid/`  
│   │   └── wf_raw_codereid_*.yml  
│   └── `playtech/`  
│       └── ...  
├── resources/  
├── .databricks/  
├── **pipeline-workflows.yaml**  
└── README.md  

🗂️ ¿Por qué separar por environments?  
Cada entorno (dev, prod) tiene su propio archivo databricks.yml que define:  
El host y path de trabajo (root_path)  
Variables propias del entorno (ej. run_as, notebook_base_*)  
Clústeres específicos (clusters.yml)  
Permite aislar configuraciones y evitar despliegues cruzados por error.  
Esto permite hacer despliegues independientes por entorno usando:  
`databricks bundle deploy -t dev`  
`databricks bundle deploy -t prod`

📦 Workflows separados por dominio funcional.  
La carpeta **workflows/** agrupa los workflows por dominio funcional (ej. bgt, codereid, playtech), lo que:  
- Facilita la localización y mantenimiento.  
- Permite dividir el trabajo por equipo. 
- Evita conflictos en desarrollos simultáneos.  

📌 Cada YAML dentro de estas carpetas representa un workflow (job) autónomo o parte de un pipeline encadenado (raw, stnd, main).

---
<a id="como_hacer_cambios"></a>
### 🔄 ¿Cómo hacer cambios?
1. Crear un nuevo archivo YAML en la carpeta correspondiente (workflows/bgt/, codereid/, etc.).
2. Referenciar notebooks con variables como:   
`notebook_path: ${var.notebook_base_bgt}/src/path/to/notebook`
3. Si se necesita un nuevo clúster, añadir en clusters.yml del entorno correspondiente.
4. Validar con:  `databricks bundle validate -t dev`     
**Tip, validacion en local para ver que yml estan incluidos** `databricks bundle validate -t dev --debug`

![alt text](resources/image.png)

🚨 Sí, cuando haces un databricks bundle deploy, los recursos que ya no están definidos en los archivos incluidos del bundle serán eliminados del workspace, siempre que:
* El recurso esté dentro del root_path definido en el databricks.yml
* El recurso haya sido previamente desplegado por ese bundle
* El recurso (ej. un job) ya no esté presente en ningún YAML incluido 

   ⚠️ Esto implica:
   Si mueves un YAML de workflows/bgt/ a workflows/archivados/ y el nuevo path no está cubierto por el include, al volver a hacer databricks bundle deploy, ese job será eliminado del workspace.
   Si escribiste mal el path o excluiste sin querer alguna subcarpeta con include:, lo que no está "visible" para el bundle se borra del workspace.
---
<a id="importante"></a>
### 🛑 Importante

Este comportamiento es deseado para mantener sincronizado el entorno con el repositorio, pero puede causar eliminaciones no intencionadas si no se usa correctamente. Revisa cuidadosamente tus includes antes de hacer deploy.

---
<a id="prevenir_errores"></a>
### ✅ Cómo prevenir errores  
1. Asegúrate de que include: capture todo lo necesario. Usa por ejemplo en databricks.yml:
    ```
     include:  
      - ../../workflows/**/*.yml
    ```
2. En Terminal Navega a la carpeta de enviroments a desplegar: 
   ```
   cd .\enviroments\dev 
   ```
  ![alt text](resources/terminal.png)

3. Valida antes de desplegar:   
   ```
   databricks bundle validate -t dev --debug
   ```
![alt text](resources/image.png)

---
<a id="nuevos_workflows"></a>
### 🧪 Añadir nuevos workflows paso a paso desde local

![alt text](resources/Diagrama_flujo_bundel.png)
<a id="step1"></a>
### 🛠 Step 1
1. Generate token in ADB
Generas un token de acceso personal en Azure Databricks para permitir la autenticación desde herramientas externas como Visual Studio o pipelines de CI/CD.  
¿Cómo se hace?  
   * Accede al portal de Databricks.  
   * Ve al menú de usuario → User Settings.  
   * En la pestaña Access tokens, haz clic en Generate new token.  
   * Asigna una descripción y tiempo de expiración, copia el token generado.  
   **Importante**: Este token solo se muestra una vez. Guárdalo en un lugar seguro.  

2. Configure Visual Studio  
Configuración del entorno de desarrollo local (VS Code) para conectarte con Databricks y trabajar con los archivos del bundle.
   * En Visual Studio Code instala desde el marketplace la extensión
   `Databricks VSCode Extension (by Databricks)`
   * Verificar o instalar Java, Databricks requiere Java para funciones relacionadas con Spark y `init_scripts`. Verifica tu versión instalada:  
   `java -version `   
   Dependiendo de la versión de Spark usada en tus jobs:  
      * Spark 3.5.0: Java 8, 11 o 17  
3. Verificar o instalar Python (versión recomendada > 3.11)
   * Revisa si tienes Python instalado: `python --version`  
   * Si no tienes Python o tu versión es < 3.11, descarga desde `python.org`
4. Instalar Databricks CLI v0.205+ (compatible con Bundles)
   * Ejecuta el siguiente comando en terminal para instalar la CLI oficial:  
      ```
         /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
      ```
      or
      ```
         winget search databricks
         winget install Databricks.DatabricksCLI
      ```
   * Luego verifica que esté correctamente instalada:
      ```
      databricks -v
      # Or:
      databricks version
    ```
<a id="step2"></a>  
### 🛠 Step 2

5. Configurar autenticación con Databricks:
   * Ejecuta desde terminal de VS 
      ```
      databricks configure --host https://adb-2693048863778335.15.azuredatabricks.net/ --profile DEFAULT
      ``` 
   * Introduce el token generado anteriormente en ADB  

⚡Esto creará el fichero ~/.databrickscfg con las credenciales necesarias para bundle deploy

<a id="step3"></a>
### 🛠  Step 3  
6. Exportar el código del job desde Databricks
   * Accede al job que deseas convertir (en la interfaz web de Databricks).
   * Haz clic en el menú ⋮ del job → `View as code`.
   * Copia XML con la definición completa del job.
7. Crea el nuevo archivo .yml en el repositorio
   * Abre Visual Studio Code en el repositorio del proyecto que contiene los Bundles.
      Navega hasta la carpeta correspondiente al dominio, por ejemplo:  
      ```
      workflows/  
         └── bgt/  
            └── victoria/
               └── bettingservice/  
                  └── wf_ejemplo.yml  
      ```
   * Crea un nuevo archivo .yml (si es un job nuevo), o edita uno existente.
8. Modifica YML code por ejemplo:

      ```
         notebook_task:
                  notebook_path: /Workspace/Users/Mi_Nombre/core.bgt_victoria/src/python/aadd/raw/bgt/check_record_checkpoint
         ```
   * Cambia a por una varible 
      
      ```
      notebook_task:
            notebook_path: ${var.notebook_base_bgt}/src/python/aadd/raw/bgt/check_record_checkpoint
      ```
   * Usa las variables definidas en el databricks.yml principal, dentro de targets  

      ```
      targets:
         dev:
            variables:
                  notebook_base_bgt: /Workspace/development/Projects/core.bgt/files
      ```
9. Modificar las definiciones de clúster (job_clusters)  
   * Cada entorno puede tener distinto pool, policy o tamaño. Utiliza variables configuradas en los ficheros: 
   ``` 
      job_clusters:
         - job_cluster_key: small_bettingservice_bets
            new_cluster: "${var.small_cluster_job}"  (Nombre de la variable)
   ```
   * Define estas variables en los archivos por entorno:
   ```
   # environments/dev/clusters.yml
   variables:
   small_cluster_job:  (Nombre de la variable)
      type: "complex"
      default:
   ```
10. Crear workflows con dependencias entre jobs (run_job_task)  
📌 En muchos casos, un workflow necesita ejecutar otros jobs como tareas. Esto se hace con el tipo de tarea run_job_task. Por ejemplo un main JOB 
Para que funcione correctamente con Databricks Bundles, sigue estos pasos:  
✅ Requisitos importantes:
      * El job_id debe referenciar otro job definido en el mismo bundle:  
      ```
      job_id: ${resources.jobs.<job_name>.id}
      ```
            Esto permite que Databricks Bundle resuelva internamente la dependencia sin necesidad de conocer el ID real de Databricks.
      El **task_key** tiene que coincidir con el nombre del job referenciado
      Esto es importante tanto por claridad como para que depends_on funcione correctamente:  
      ```
      task_key: wf_raw_bgt_victoria_bettingservice_bets
      job_id: ${resources.jobs.wf_raw_bgt_victoria_bettingservice_bets.id}
      ```
      El job referenciado (wf_raw_bgt...) debe estar incluido en el bundle  
      Por ejemplo:  
      ```
      # workflows/bgt/victoria/wf_raw_bgt_victoria_bettingservice_bets.yml
      resources:
      jobs:
         wf_raw_bgt_victoria_bettingservice_bets:
            name: wf_raw_bgt_victoria_bettingservice_bets
            ...
      ```
      Ambos YAML deben estar incluidos en el bundle vía `include` en `databricks.yml`:   
      ```
      # en enviroments/dev/databricks.yml 
      # y en enviroments/prod/databricks.yml

      include:
      - ../../workflows/bgt/*/*/*.yml
      ```
<a id="step4"></a>  
### 🛠 Step 4
11. Validación y despliegue final de los workflows  
🎯 Una vez creados o modificados los archivos .yml, es fundamental validar el bundle correctamente para evitar errores y asegurar que no se eliminen jobs ya desplegados en el entorno.  
**Paso a paso para validar el bundle localmente**  
      * Abre una terminal y sitúate en la carpeta del entorno:  
      ```
      cd ./enviroments/dev
      ```
      * Ejecuta la validación detallada con --debug para inspeccionar el procesamiento de los includes:  
      ```
      databricks bundle validate -t dev --debug
      ```
      * Durante la validación con --debug, asegúrate de que aparecen todos los .yml:
      ```
         ProcessRootIncludes: workflows/bgt/wf_raw_bgt_....yml
         ProcessRootIncludes: workflows/playtech/wf_main_playtech_....yml
         ...
      ```
      Esto indica que todas las definiciones de workflows (job) están siendo correctamente incluidas.  

      ❗⚠️ Si un .yml no está incluido, Databricks lo interpretará como eliminado y lo eliminará del Workspace durante el deploy.

      ✅ Si la validación es correcta:
      Revisa que no haya errores ni advertencias sobre referencias a jobs inexistentes, paths inválidos o variables no definidas.  
      * Haz commit a tu rama (ej. feature/deploy_workflows) con los cambios validados.  
      * Abre un Pull Request (PR) contra development o main.  

![alt text](resources/Diagrama_Assert_Bundel.png)

----
<a id="despliegue_automatico"></a>  
### 🚀 Despliegue automático
Si el PR es aprobado y la pipeline CI/CD está correctamente configurada por ramas:  
Al hacer merge a `development` o `main`, el bundle se desplegará automáticamente al entorno correspondiente (dev o prod).  
Los workflows definidos serán creados o actualizados en el Workspace de Databricks sin intervención manual.

<a id="uso-de-git-y-ramas"></a>
## 🌿 Uso de Git y ramas:  
Se deben seguir las buenas prácticas de Git:  
Ramas:
- deployment  *Rama del **desarrollo estable**
- staging *Rama **QA**
- production *rama de **PRODUCCION**
- feature/<ejemplo_BettingService> *para nuevas funcionalidades.
- fix/<ejemplo_PaymentService> *para correcciones describe si es una solución de un bug.
- refactor/<ejemplo_PaymentService> *Describe si se ha añadido un refactor del código
- test/<ejemplo_ejemplo> *para pruebas.

❗ Todo cambio debe pasar por revisión vía Pull Request. 

❗ Commits claros y descriptivos.  

### Recomendaciones
✅ Trabajar con **Git** de manera efectiva implica seguir buenas prácticas
que faciliten la colaboración y la gestión del código. Una de las prácticas esenciales es realizar "pull requests" (PR) de manera regular.
Aquí hay algunas recomendaciones:  
**Frecuencia de Pull Requests:**  
- Completar Pull request Squash commit, cuando se fusiona Squash, es una buena práctica **eliminar la rama de origen**.
- La eliminación de la rama de origen **evita la confusión**, ya que la rama del tema en sí no tiene una confirmación que la fusione con la rama predeterminada.  

**Pequeños y Frecuentes:**
- Realiza pull requests pequeños y frecuentes en lugar de grandes cambios masivos. Esto facilita la revisión y la integración continua.  

**Al Finalizar Funcionalidades o Tareas:**
- Haz pull requests al completar **una tarea o una funcionalidad**. Esto permite una revisión más enfocada y ayuda a mantener un historial claro de los cambios.  

**Preferiblemente Diarios o Semanales:**
- Dependiendo del ritmo de desarrollo de tu equipo, considera hacer pull requests diarios o al menos semanalmente. Esto ayuda a evitar conflictos importantes y a mantener una integración continua.  

**Ramas de Funcionalidad:**
**Crea Ramas Separadas:**
- Trabaja en ramas específicas para **cada funcionalidad o tarea**. Esto facilita la revisión y la integración, además de minimizar conflictos  

 **Nombre Descriptivo:**
- Dale nombres descriptivos a tus ramas para que otros desarrolladores puedan entender fácilmente el propósito de cada una.  

**Comentarios y Descripciones Claras:**  
**Explica Cambios Relevantes:**   
- Añade descripciones claras a tus pull requests explicando qué cambios realizaste y por qué. Esto ayuda a los revisores a entender y validar tus modificaciones.  

**Incluye Contexto:** 

- Proporciona contexto sobre el problema que estás abordando o la función que estás implementando. Esto facilita la revisión y la toma de decisiones.

<a id="buenas-practicas-adicionales"></a>
## ✅ Buenas prácticas adicionales
 
- Revisar dependencias y versiones antes de publicar.
- Mantener el README.md actualizado con cualquier cambio estructural relevante.
- Incluir tests mínimos cuando se modifiquen funciones críticas.
- Documentar cualquier decisión técnica significativa.
- ⚠️ Incluir gráficos, esquemas o cualquier información visual/técnica útil que facilite la comprensión del proyecto y sus componentes.




