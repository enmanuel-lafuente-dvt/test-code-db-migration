# [GCP AADD] Levantamiento Informacion Data 16-09 - Transcripción

**Juan Carlos Basurto Davila**: Ay, creo que estamos ahí bien, Ángel, Ángel, creo que no quería que lo graben. Eso fue broma. Bien, ya que van teniendo accesos con las cuentas de code, lo siguiente sería. Agregarlo a un grupo de Entra ID que les permitiría acceder también a nuestro a nuestro proyecto Underbox y en especial al repositorio que tenemos de vamos de Neo Data Platform, que como ya saben, bueno, ahora estamos. Nos quedan como unas 12 tablas de validar y con eso pues ya tendríamos en principio todas las todo, digamos, esa parte de apuestas deportivas finalizadas. ¿Entiendo que ustedes han de tener un código que lo recibieron hace cuánto me dijiste?

**Miguel Traspuesto**: Ay, yo lo recibí hace, o sea, bueno, yo nosotros hace una semana.

**Juan Carlos Basurto Davila**: Ten.

**Miguel Traspuesto**: ¿Cuándo fue enviado eso a Alberto? No lo sé.

**Juan Carlos Basurto Davila**: No. Vale, pero bueno, de todos modos, nada mejor que tener la última versión

**Miguel Traspuesto**: Pues voy a mirar.

**Juan Carlos Basurto Davila**: siempre. Entonces con esa versión ya pueden este, digamos. Me Por ello es muy importante que tengan la cuenta como tal de Equadre, así que a ver si mañana puedo ir directamente en persona con SAU para resolver cualquier problema. Si quieren ahí nos Miguel, lo único que te pediría es que estés tú conectado con la cuenta para poder.

**Miguel Traspuesto**: Okay.

**Juan Carlos Basurto Davila**: ¿Chatear y estar ahí, no? Y poder resolver para el resto en vivo

**Miguel Traspuesto**: Sí, sí, sí.

**Juan Carlos Basurto Davila**: que, bueno, al final del día, si no pueden ir a la oficina, conviene hacer esa llamada y pues tener ahí con salva.

**Miguel Traspuesto**: Sí, yo me quedo con el Teams abierto y si tal

**Jose Antonio PILARTES**: Parada.

**Miguel Traspuesto**: contesto y ya paso el mensaje a pues a quien toque a Ángel José Urbano o cualquiera de los otros. Sí, solo por decirte, Alberto,

**Juan Carlos Basurto Davila**: Perfecting.

**Miguel Traspuesto**: tu bio a Drive de la documentación del proyecto. El día 29 de junio, por darte una fecha, igual ha recibido unos días antes, pero su versión es del 29 de junio.

**Juan Carlos Basurto Davila**: Vale, entonces voy a asumir que es desactualizada porque sí que han hecho, sí que han avanzado con validaciones y cuando se valida, pues hay cambios en el código y bueno,

**Miguel Traspuesto**: Niños.

**Juan Carlos Basurto Davila**: se imaginan, no vale.

**Miguel Traspuesto**: Sí, pero bueno, o sea, como primera versión nos viene bien, si es parte de validación y correcciones, serán cambios menores. Vamos a decir, vamos a suponer. De todas maneras, pues lo vamos tirando y cuando tengamos acceso al repositorio de código, ya final ya sí que tenemos acceso a la última versión y por lo tanto será lo que hay ahora.

**Juan Carlos Basurto Davila**: Perfecto, vale, bueno, compartiendo con todo el mundo lo último que hemos conversado, aquí hay 2 documentos que nos han solicitado de botín completar. Hay uno que tiene, digamos, una solicitud de documentación que va por parte de arquitectura, sistemas, modelos, datos de. ¿Modelos de datos, temas de negocio a infraestructura que me imagino que la parte de la infraestructura la llevarán directamente con el equipo de infra, verdad?

**Miguel Traspuesto**: Hm.

**Juan Carlos Basurto Davila**: Y luego hemos definido también. And. Digamos responsables para obtener la información. Mucho de ello lo conversamos en la reunión pasada, que Pablo es quien más contexto tiene sobre la parte de ingeniería, de arquitectura de apuestas deportivas. La parte de seguridad y cumplimiento lo va a llevar Sergio Rodríguez y Enrique, que hoy día no van a poder este estar en la reunión y bueno, y Devox Zifra nos va a ayudar Ignacio. Y así también como en la parte funcional del negocio. Y bueno, aquí también, ya que está Anderson, no lo queríamos tirar bajo del camión, pero también va a estar aquí metido en esto. Vale, listo. Entonces, mucha de esta documentación, como lo hemos conversado, vamos a tener que levantarla desde cero. Y con la ayuda de Pablo, vale, porque no tendremos algunas algunas partes como diagramas de arquitectura, por ejemplo, o el famoso Excel que les he dicho que Pablo les tiene que pasar del que describe todos los orígenes relacionados a apuestas deportivas. Más la parte de transformaciones y luego, finalmente, la última parte que es la de. digamos, la capa de presentación, no los modelos semánticos y tal que en principio deberían en bit query lo que hemos dicho, no vale, luego está este documento y está este otro que sí que requiere un poco más trabajo de lo que entre lo que vamos conversando ahora en las reuniones y que ustedes lo van a ir completando, nos van a ayudar completando y nosotros también lo vamos nutriendo. Que va por tiene una serie de preguntas clave relacionadas a negocio, arquitectura, ingeniería, seguridad. Y bueno, esto está ligado a lo que ya vimos de la. Del de las responsabilidades, no también. Para hacer para completar. Bien poco para contextualizarlo, Javi, ya que estás ahora en esta reunión y darte un poco de más de contexto, vale. Habíamos revisado. Hasta. La última vez hasta justamente esta parte que estás señalado tú, no, Miguel. Un poco antes de esto. Sin contar con seguridad y compliance.

**Miguel Traspuesto**: Please. A ver, sí, no, sí que hay algunas cosas que me gustaría recalcar bastante más. O sea, que me gustaría tener, tener recalcar,

**Juan Carlos Basurto Davila**: Fine.

**Miguel Traspuesto**: como por ejemplo, los casos de uso, que sí que hablamos, que pues hay muchos, etcétera, etcétera, pero concretar algunos de acuerdo, que no tiene que ser ahora, pero tener un. No sé decir tú. Un top 5 o un. O un de los casos que más prioridad le veis a implementar. después de este de este caso de uso de implementar en mi query que si esto va a ser un vale si en los casos de uso dejamos más alto nivel de pues vamos a conectar un power bi y vamos a dar acceso a equipos de tal Pues bien lo dejamos ahí

**Juan Carlos Basurto Davila**: Sí.

**Miguel Traspuesto**: pero si alguno más pues nada Cuando lo tengáis claro, se describe y ya está, vale.

**Juan Carlos Basurto Davila**: Vale, aquí de entrada, 2 básicos son reportes que hoy ya se

**Miguel Traspuesto**: Mimo.

**Juan Carlos Basurto Davila**: presentan en Power Bi. Se usa Power Bi para presentarse para

**Miguel Traspuesto**: Boom.

**Juan Carlos Basurto Davila**: diversos equipos y que consumen de bueno diversos orígenes. Hay uno que es literalmente bueno, la parte central de todo es el cubo de producto, ¿no? Que en principio tiene que migrarse y eso nutre reportes, múltiples reportes. Los detalles te los puede dar Pablo, pero esos 2 casos de uso creería yo. O sea, bueno, si lo puedes considerar el caso de uso, uno, todos los informes que. Que vienen de todas esas transformaciones, tienen que llegar a ser básicamente transparentes para el usuario final, es decir, el mismo modelo de datos construirlo y por qué no optimizarlo, pero que se pueda.

**Miguel Traspuesto**: Mhm.

**Juan Carlos Basurto Davila**: Tener ahora en Google y luego y luego está el cubo. Pablo, si nos dieras más precisión en esto, sería maravilloso.

**Pablo Martinez Arag&#243;n**: En general, el consumo de datos seleccional es el consumo de modelo analítico, con lo cual al hacer un caso de usos sobre informes podríamos sacar una informe, pero si antes el modelo, los informes no sirve. Vale, Miguel, entonces aquí podemos sacar un top top 5 de informes más o menos, pero si no tenéis el modelo analítico montado. Que consume directamente el analítico complicado a ser. Okay.

**Miguel Traspuesto**: Vale, pero eso piensa que. No, aunque no estén montado, es un modelo analítico o aunque no esté montado nada todavía en mi query.

**Pablo Martinez Arag&#243;n**: Sí. sí.

**Miguel Traspuesto**: ¿Son objetivos a tener, no?

**Pablo Martinez Arag&#243;n**: El El objetivo a tener simplemente es tú tienes un cubo analítico actualmente en la casa que consume muchos departamentos. Vale, hay autoconsumo, con lo cual controlar el eje de qué información se está utilizando es complicado y hay mucho autoconsumo. Vale, y lo que se puso encima de la mesa de Miguel es tú tienes también esta migración del eje. Habrá que montar un modelo en el cual se consuma la información. Vale, si no se ha, se consuma la información.

**Miguel Traspuesto**: ¿Se confirma qué, perdón? Oh.

**Pablo Martinez Arag&#243;n**: Vale, entonces la ayer hablamos otro día de la conversación es tener todos indicadores y KPIsy es hacer una exportación de la estructura de datos del modelo analítico, que eso os lo doy y os lo subo hoy. Vale, estaba sacando toda la bastión de datos de orígenes que me pedíais origen de datos, eso lo tengo recopilado y me queda parte del modelo analítico. Vale, entonces de ahí ya sacaréis. Una definición de esos indicadores vale que diríamos esos KPIs que se utilizan, cuál es su fórmula y cómo se utilizan. No.

**Miguel Traspuesto**: Okay.

**Juan Carlos Basurto Davila**: Hay algo muy importante que me estoy, me estoy. Me estoy un poco saltando el tema que me estás diciendo porque hay algo que hemos hemos hablado recientemente que gira en torno a cómo va a ser mi grado esto también hoy por hoy. Corrígeme, Pablo, si estoy equivocado, pero 70% de todo lo que tiene que ver con apuestas deportivas ya lo tenemos en código que ustedes ya han recibido y que van a tener acceso a un DevOps y está hoy con código. Entonces, en principio, aunque no han levantado toda la información, a priori nosotros pensamos que esto va a ser llevado con el mismo código hacia Dataproc, por ejemplo, en vez de como lo que está en Databrix. Es correcto hasta ahí.

**Miguel Traspuesto**: Right there.

**Juan Carlos Basurto Davila**: Vale, sí.

**Miguel Traspuesto**: En definición es la idea. En la práctica, cuando vayamos enterándonos más al detalle de qué es lo que tenéis, pues igual os digo, oye, pues igual en vez de usar Dataprock, igual hay que pensar una alternativa. Yo que sé, si por volumen es demasiado grande y. Con Dataprox se puede, se podrá hacer, pero no paga el tiro. Es decir, hay una alternativa más barata para volúmenes tan grandes. Pues mira, os proponemos la alternativa más barata, por supuesto. Pero hasta que no nos metamos, no te voy a decir ni el uno ni el otro,

**Juan Carlos Basurto Davila**: I know.

**Miguel Traspuesto**: pero la idea es Dataprox se conecta con las cadenas JDBC o las gerenciales de la API o lo que sea. Se conecta al origen en la primera iteración, pues tardará el proceso lo que tenga que tardar. Consumir algo que tenga que consumir, moverá todo y luego ya nos vamos a. A gestión incrementales para no volver todo el volumen de datos todos los días, por supuesto.

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: Pero lo que te digo, que un SQL Server consideramos que es más operativo y más barato. Deciros un oye, pues generáis un backup de la distancia, la recuperamos nosotros en un SQL Server y de ahí lo enchufamos a Bitcoin y con un DataStream porque sale más barato, pues lo hacemos así. Ocho, vamos a una tación directamente, pues lo hacemos así.

**Juan Carlos Basurto Davila**: Mhm. Bye. Moving.

**Miguel Traspuesto**: Uno Vale, en cuanto a KPIs y herramientas de BI, etcétera, está todo claro porque Pablo Llamarichu lo estás exportando los KPIs, herramienta de BI va a ser Power BI,

**Pablo Martinez Arag&#243;n**: Correcto, eso es.

**Miguel Traspuesto**: o sea que ataca. Vamos a saltar directamente a temas de historicidad y tal, que esto lo comentamos por encima, pero no recuerdo que llegásemos a cerrar nada. Sobre si tenéis algún tipo de gestión de históricos dentro del pipeline o queréis tener. ¿O consideráis útil tener?

**Pablo Martinez Arag&#243;n**: Gestión de históricos.

**Miguel Traspuesto**: Sí, esto histórico de cambios.

**Pablo Martinez Arag&#243;n**: Sí, pero eso depende. Imagino que está a nivel, esto es más obligado a nivel dimensional, no a nivel hecho.

**Miguel Traspuesto**: E.

**Pablo Martinez Arag&#243;n**: Actualmente vas a vas a encontrar que hay elementos que sí tienen ese control de cambio, pero porque te lo hace de origen, básicamente tiene un historificación y en otros momentos, y también entonces cogemos la foto que hay en el propio origen y la volcamos, no hay historificación. Juan.

**Miguel Traspuesto**: Vale. En cuanto a tiempos de latencias, etcétera. ¿Consideráis tiempo real en algún momento? ¿Van a ser sincronizaciones? ¿Vais a querer sincronizaciones horarias, minutarias, diarias, semanales? ¿Según entiendo que esto va a depender del caso de uso, vale, pero siento que son informes de Power Bi la mayoría de las cosas que vamos a

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: tratar que vamos a tirar diarias, no?

**Pablo Martinez Arag&#243;n**: Te vas a encontrar a ver del eje de datos desde la descarga de capa bronce, transformaciones y luego la subida al gold. Nosotros en la parte del eje de apuestas tenemos 3 ejecuciones diarias porque tenemos un marco temporal diferente por cada país. Vale entender que tenemos datos del eje de España, del eje de México, del eje de Argentina, con lo cual tienes que cubrir diferentes ámbitos. Y además, esto al final damos servicios a diferentes áreas, con lo cual ahí el paraguas que tenemos son 3 ejecuciones diarias más o menos. Vale, de aquí ya dependerá también cómo queramos otra estrategia de la descarga a nivel browse. Si va a ser una ejecución, si interesa hacer ejecuciones más cortas, más periódicas por la volumetría de datos. Vale, el documentabas igual que estrategia a seguir en el caso de coste beneficio. Vale, porque los incrementales pueden ser algunos muy pequeñitos, con lo cual igual no conocen diaria suficiente, pero en otros casos sí que tiene igual que ese continuo por los volúmenes que manejamos. vale. Aquí nosotros tenemos en ciertos casos ejecuciones, una ejecución diaria y en muchos casos ejecuciones cada 30 minutos, cada 15 o cada hora, dependiendo de la situación, ¿vale? Pero esto, bueno, se puede, se puede ver durante el flujo del

**Miguel Traspuesto**: Lots.

**Pablo Martinez Arag&#243;n**: proyecto. Vale, no es algo cerrado, sino también vuestras recomendaciones serán las que también nos marquen un poco cuáles serían las mejores situaciones en los casos de uso. Inicialmente el analítico tener en cuenta que es su tierra de día, es decir, el día 16, el día 16 en función actual queremos cerrar un poco el ámbito de negocio del día 15. Vale. Entonces bueno. Dicho esto, qué lo tenemos que ver.

**Miguel Traspuesto**: Vale, Luis. Vale, pero al margen de ver una relación de coste-beneficio para definir esos tiempos, tenéis horarios de cuándo es lo que se considera cierre de día, cierre de mes, cierre de semana, etcétera. en plan de.

**Pablo Martinez Arag&#243;n**: El cierre, mira, el cierre sí, el cierre diario básicamente, o sea, tienes manejamos 2 ejes calendarios, el eje de la cero cero, obviamente cuando cierras el día básicamente, y luego tienes un movimiento de horario que es a las 6:00 de la mañana. Vale, que es una jornada de negocio. Vale, entonces para cierre de negocio a España, vale. En muchos casos se cierra a las 7:00 de la mañana día de hoy. Vale, con lo cual al final las incuciones tienes como ejecuciones, una que cierre el día cero cero, pero las te cubren, con lo cual al lanzar las 8 mañana cubriría las cero cero porque nadie por la noche va a mirar el dato. Vale, te va a cubrir lo mismo exactamente con el eje de latinoamérica. Vale, es decir, Latinoamérica al final tenemos un decalaje de tiempo en torno a 7 horas aproximadamente, que es el que más le costa, creo que es más o menos en México, que son 7 horas. Con lo cual, si tienes una jornada de negocio que hacemos más otras 7 horas, que es la de o sea la local y luego la de negocio. Al final, bueno, pues tienes diferentes ejecuciones. Por eso un poco el la ejecución la intentamos cubrir siempre con esas 2 líneas, la de negocio y la de calendario natural

**Miguel Traspuesto**: No.

**Pablo Martinez Arag&#243;n**: del eje local. Hola.

**Miguel Traspuesto**: Vale, digamos que eso de la de negocio va a ser las 7:00 de la mañana con el huso horario de la persona y el cierre de mes es

**Pablo Martinez Arag&#243;n**: Correcto.

**Miguel Traspuesto**: importante para vosotros que sea el día 10 de.

**Pablo Martinez Arag&#243;n**: Esa exactamente exactamente exactamente igual, exactamente igual. Tú no la cierras al mes, vale, está cerrando el día uno. Vale, el día uno, si tú cierras que es el día anterior,

**Miguel Traspuesto**: Sí.

**Pablo Martinez Arag&#243;n**: es decir, cubres el día anterior, está cerrando el día uno. Es decir, la ejecución básicamente va siempre incrementales diarias.

**Miguel Traspuesto**: vale.

**Pablo Martinez Arag&#243;n**: Todo lo que has descargado del eje diario me estabas cubriendo el semanal,

**Miguel Traspuesto**: Vale, sí, no, pero o sea, mi pregunta más si va por me han pasado

**Pablo Martinez Arag&#243;n**: el quincenario y el mensual, vale.

**Miguel Traspuesto**: con algunos clientes que ellos consideran el cierre de mes, cierre oficial, digamos, de cuentas, historias, el día 10 porque dan esos 10 días que más o menos 2 semanitas, 2 semanitas y media, 2 semanitas. Para ciertas correcciones o ciertas cosas que llegan tarde, tal y cual que dé tiempo tener un poco de margen, no ser tan estrictos de el día uno chapamos mes y el número que salga es el número del mes. Era por si teníais algo similar.

**Pablo Martinez Arag&#243;n**: No, además, incluso nosotros en apuestas intentamos también coger por temas de casuística de negocio.

**Miguel Traspuesto**: No.

**Pablo Martinez Arag&#243;n**: La recarga de datos incluso es un poco más. Es decir, el día siempre cubrimos un escenario siempre a centrar una ventana de tiempo de más de x días a recargar, a recargar. Vale, esto lo veremos, vale, pero tenéis en cuenta que los volúmenes que vamos a manejar a nivel capa gol

**Miguel Traspuesto**: Right.

**Pablo Martinez Arag&#243;n**: seguramente en algún eje tradicional. Sean, lo veremos, siempre los sistemas, siempre los tenemos paramelizados para que carguen siempre de la mejor último registro persistido, le restamos un equis horas, días o lo que fuese, vale, para que la recarga sea más amplia.

**Miguel Traspuesto**: Vale, aquí sí que es verdad que esto es más de seguridad, que no sé si la persona que va a estar más encarada de seguridad está aquí, pero lo hablamos el otro día también. Tiene que ver tanto con seguridad de recursos de infraestructuras y como. Seguridad de los datos en sí que tendríamos si tenéis identificado. Por perfiles y por información. ¿Qué ve cada persona, quién ve qué o hasta qué nivel ve? Y segundo, lo mismo para la cómo tenéis arquitectura de la parte de seguridad de acceso a los recursos, por ejemplo, el hecho de que nosotros como este nos vayamos a ir a la parte de voz para ver el código. Si tenéis ya estandarizado un conjunto de permisos, accesos y procesos para llegar allí, o cómo funciona también el equipo a nivel de sobre código, infraestructura, etcétera.

**Juan Carlos Basurto Davila**: Voy a hablar por la gente de seguridad que no está aquí y por la gente de Infra,

**Miguel Traspuesto**: I'm doing.

**Juan Carlos Basurto Davila**: que tampoco está aquí, pero es que hay 3 niveles de responsabilidades, digámoslo así, uno sobre lo que engloba los grupos de recursos y ahorita pensando en Azure específicamente, no, entonces Codere. Funciona con base a bueno, cada proyecto o cada área tiene sus grupos de recursos que están dentro de la red corporativa de Ecoadre, por lo que pasamos a través de ese firewall que ellos configuran ellos. Quiero decir ciberseguridad, no Enrique y Sergio que no están aquí. Luego otro nivel es casualmente. La gestión del IAM que a nivel de Azure, claro que como internos nosotros tenemos dependiendo del proyecto, dependiendo de la de la necesidad, pues diferentes niveles de permiso de acceso. A los recursos y luego el tercero es ya entrando data brix y a los datos que eso,

**Miguel Traspuesto**: Hmm.

**Juan Carlos Basurto Davila**: por cierto, la segunda que mencioné más políticas control de infra, digo infra es quien quien maneja, quien puede ver qué cosa digo o el cambio de la gestión y luego lo que está dentro de la. Plataformas de las herramientas, como por ejemplo Databricks. Ahí sí, el equipo de data tiene control sobre, bueno, más que control, digámoslo gestión sobre quién accede a qué datos, quién puede, por ejemplo, levantar clusters en Databricks. Y incluso en orígenes, control y administración del de los SQL Servers y lo mismo pasa con el Power BI, que finalmente es donde se presenta la información.

**Miguel Traspuesto**: Vale, y respecto a la parte de datos, bueno, en verdad, o sea, en los 3 vale, pero respecto de la parte de datos, el hecho de saber quién puede ver qué o quién puede hacer qué con los datos lo tenéis documentado o es algo que hay que ir a ver al el código en sí para saber qué grupos de personas o qué personas pueden hacer qué. ¿O ver qué?

**Juan Carlos Basurto Davila**: Bueno, en Databricks, como todavía no estamos explotando en producción, esto no tenemos, no estamos finalizando el proyecto. No hay esa definición todavía porque la idea era que eventualmente esto reemplace,

**Miguel Traspuesto**: No.

**Juan Carlos Basurto Davila**: no el cubo, pero ahora resulta que lo va a hacer Google, no para la parte de del cubo, ahí sí que hay otro. Asís que lo conocemos Pablo, de que claro, se lleva una gestión de quién puede acceder y quién no. Y ahí, pues claro, va a depender de los equipos, que si es equipo de latam, que si es equipo de no sé, de del online, de no de muchos, muchos tipos de equipos.

**Miguel Traspuesto**: Y.

**Juan Carlos Basurto Davila**: Y luego también están los informes que los informes. Eso ya se manejan fuera de bueno, en el modelo semántico finalmente que está publicado en Power BI, que eso es otra historia, pero a los datos, a los datos, incluso todas estas capas, pues eso sí que hay control sobre sobre quién lo hace y diría un poco más cerrado,

**Miguel Traspuesto**: Vale.

**Juan Carlos Basurto Davila**: porque aquí hablando por Pablo. Los paquetes sí que no todo el mundo puede ver qué es lo que hay o cómo se transforman esos datos. Aquí, Pablo, si estoy hablando, si estoy,

**Miguel Traspuesto**: Vale, y eso.

**Juan Carlos Basurto Davila**: estoy equivocado en algo, corrígeme.

**Pablo Martinez Arag&#243;n**: A ver, esto, Miguel, te cuento en la parte analítica, voy para el final, vale, la parte analítica, dado la autoría de Sox, si esto tiene que ser exactamente igual, vale, tenemos un grupo de seguridad en la casa donde tenemos todo el pool de miembros que pueden acceder a la parte analítica, vale, con lo cual al final. Deberíamos y se debe mantener el mismo escenario, porque la gestión de altas y bajas se hace sobre seguro. Y el control de la autoría es asesores. Luego tenemos esos a nivel de consumo. Luego, a nivel de administradores de la plataforma, nos pasa lo mismo dentro de la parte de los recursos de Azure. Este es un recurso como tal. Vale, hay enganchados administradores de ese de ese recurso. Vale, son los que gestiono básicamente. La operativa, los despliegues dentro de la falta analítica, vale, bueno. Entonces, siempre tenemos un grupo de seguridad, vale, y así controlamos las altas y las bajas.

**Miguel Traspuesto**: Sí.

**Pablo Martinez Arag&#243;n**: Vale, todo eso tiene que ser siempre mediante un ticket, una evidencia de altas, bajas y modificación. Vale, altas y bajas, modificaciones no, porque no tiene sentido altas y bajas. Vale, entonces es la forma de actuar y luego se hace una siempre una auditoría cada. 6 meses si mal recuerdo sobre estos grupos de seguridad que pertenecen a este recurso. Vale, eso es la parte de analítica en la parte de los procesos. Vale, actualmente solamente el equipo de data ese que gobierna junto también un poco el equipo de soporte, no porque tiene que dar soporte a. La ejecución de procesos y mantenimiento de procesos vale, no tiene operativas sobre sobreescribir o mantener datos, sino solamente ejecución y en algún caso si es necesario se le podía dar, pero se distinguen 2 personas dentro del host. Que puedan tener procesos de la administración vale sobre eje de procesos o de la capa de procesamiento de cyberstaging, vale técnica. Vale, porque la capa está en la parte de abajo que también tenemos a nivel nominativo SQL, no con usuarios de dominio, sino con usuarios de SQL Server. vale. Que son los de la ejecución de los servicios dentro de la de los procesos, vale, o sea, para poder escribir, borrar, regenerar estructura de datos, etcétera, vale. Entonces, aquí hay un coto en que el soporte tendrá que tener un servicio de un cometido de mantenimiento, infraestructura, un comité mayor de administrar los recursos, vale, y la capa de equipo data tiene esa capacidad de poder gestionar a nivel de la administración la parte del de la información. ¿Vale, y los pipelines, vale?

**Miguel Traspuesto**: Vale.

**Pablo Martinez Arag&#243;n**: ¿Qué más? Y luego toda parte de, dime.

**Miguel Traspuesto**: ¿Y tenéis, tenéis por ahí ese? Pablo, tenéis listado en un Excel o en una lista de SharePoint o lo que sea. Ese rol de administrador de infraestructura, rol de administrador de los pipelines de la parte de data, etcétera. ¿Un como listado de errores y una

**Pablo Martinez Arag&#243;n**: Mm.

**Miguel Traspuesto**: descripción o un puede hacer qué?

**Pablo Martinez Arag&#243;n**: No.

**Miguel Traspuesto**: Y luego, en última instancia, aún responsable de la infraestructura

**Pablo Martinez Arag&#243;n**: No, pero lo, pero lo creamos si quieres, no, a día de hoy no, no sé cuándo de nada.

**Miguel Traspuesto**: persona. Nos vendría bien, nos vendría bien o en algún momento revisarlo, mirar uno a uno, no, que esto es lo que tenéis para intentar lógicamente la parte de infraestructura azure, pues no vamos a tocar mucha cosa, pero puede que les venga bien al equipo de infraestructura para que repliquen algo similar y que os sea cómodo en infraestructura Google y tengáis vuestro responsable de infraestructura Google, vuestro responsable de Google, etcétera.

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: Y si bitcoin al final va a ser el la herramienta final, pues esa estructura de permisos sobre bitcoin y que debe tener el equipo de data, pues tenerle también lo más fiel posible a lo que tenéis.

**Pablo Martinez Arag&#243;n**: Vale.

**Miguel Traspuesto**: O proponeros mejoras si consideramos que hay alguna mejora también, claro.

**Pablo Martinez Arag&#243;n**: Claro, actualmente de todos los detalles es diferente. Lo hemos concebido como grupos de seguridad en base a permisos dentro de la gestión del catálogo. ¿Vale? ¿Y que son al final el grupo de seguridad? O sea, es decir, tú sientes un equipo de desarrolladores, pues ya tenemos que a un grupo de seguridad por cada Workspace creado en Databrix, vale, donde se le dan permisos en la capa en el Workspace de desarrollo para hacer desarrollo. Vale, en la capa de calidad, así como está en otros grupos de seguridad. Que es a nivel de pruebas testerita que tienen a su cometido y en productivo más grande pagol. Estará soporte, vale como tal para revisar el eje de procesos. Obviamente, siempre arriba está como eje de administradores, pues los owners y los infraestructuras. Vale, eso es algo lógico. Y luego tenemos una capacidad de web específico de consumo, que es lo que antes hablaba Juan Carlos, vale aquí.

**Miguel Traspuesto**: Sí.

**Pablo Martinez Arag&#243;n**: Los el rol de momento se ha tenido porque si viera que la capa consumo aquí se va a dividir en 2 ejes. Vale, Power Bay tiene 2, le vamos a dar 2 sabores, sabor de aquel conjunto de atas que es un pequeño y que podemos generar un modelo solántico pequeño, importable y que es un refresco programado. Vale, con lo cual al final ahí seguramente la capa de seguridad será a nivel de. Rol dentro de ese modelo semántico y aquellos que realmente son con sus, o sea, el ámbito de consumo de datos es muy grande. Vale, se dan consumo directamente conectados con un serverless o aparte de Google será diferente, pero bueno, será delegado a esa seguridad, vale a la capa de. De consumo, creando grupos de seguridades y consumidores en base a, pues eso, a catálogos. Es decir, aquí la gobernanza del dato se va a tener que mantener. Vale, porque obviamente,

**Miguel Traspuesto**: Yeah.

**Pablo Martinez Arag&#243;n**: el lunes de datos de retail apuestas va a ser un equipo de retail en la parte de Latinoamérica, Panamá será otro, es decir. Cada uno tenga su gobernanza y su y ahora también elementos de una persona pueda ver toda la información. Vale, entonces tenemos que ser un poco, tenemos que mantener esa línea de de gobierno, vale, en base a la información.

**Miguel Traspuesto**: Sí. Vale, sí, por eso te digo que si tenemos la si la tenemos la mayor cantidad de documentación posible relacionada a esto, nos va a ser más fácil entenderla para poder replicarla dentro de GPP.

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: Vale, entendido. Respecto a temas de infraestructura dentro de Azure, bueno, primera pregunta, entiendo que usaréis Azure Devox como gestor, repositorios, tareas, proyectos, pipelines, despliegue, etcétera. ¿O estáis fuera de la parte de Devox?

**Juan Carlos Basurto Davila**: Hemos sí, ¿qué pasa? Bueno, esto creo que competiría más, no sé si a infraestructura, pero en principio mantendríamos de voz.

**Miguel Traspuesto**: Vale. Vale, en algún momento, por supuesto, habrá que dar de alta un proyecto de azules de box con toda esta parte. No sé si tenéis separado, que imagino que sí, código de infraestructura de código funcional o. Si tenéis separado por proyecto, si tenéis un monolito, no sé muy bien, uno si lo conocéis, que no sé si estará aquí el de la estructura y 2 como lo tenéis.

**Pablo Martinez Arag&#243;n**: Pues a ver, Miguel, aquí, aparte de infraestructura, no lo sé porque no desconozco muy bien cómo se han hecho el clic.

**Miguel Traspuesto**: No.

**Pablo Martinez Arag&#243;n**: Si son en la parte de lata, sí tenemos proyecto donde al final. Pues es esto generar nuestro equipo dentro de ese proyecto. Vale, cada hay otros grupos de seguridad que van relacionados también un poco a lo que te contaba es con Data Bricks. Vale, porque la persona que entra a desarrollador sí que ya tiene un dentro de ese proyecto, dentro de Developer, va a caer automáticamente. Vale, entonces. Hay cierta relación también del grupo de seguridad con la parte de la voz. Vale, ahora los aprobadores, obviamente, porque sabes que al final el lujo decirle

**Miguel Traspuesto**: Mhm.

**Pablo Martinez Arag&#243;n**: tiene que tener aprobador. Y bueno, no sé, al final es una cuestión de gestionar los equipos dentro de la parte del proyecto data, que aquí es más el ecosistema de pairines. Vale, y despliegues, vale, y el equipo de Infras no tengo ni idea

**Miguel Traspuesto**: Perfect.

**Pablo Martinez Arag&#243;n**: aquí no te puedo decir porque no eso habría que hablarlo con Miguel Ángel si

**Miguel Traspuesto**: Vale.

**Pablo Martinez Arag&#243;n**: realmente tienen ellos su entorno propio, su entorno propio, vale, o pues sea otra organización o quieren reutilizar el nuestro vale como eje de proyecto y se crea un proyecto para la parte de la estructura de. De Google y ya está, pero aquí esto es más, una pregunta a mí.

**Miguel Traspuesto**: Mm. Sí, vale, bueno, pues voy a ya lo tocaremos cuando llegue, cuando nos juntemos con él. Vale, dentro de entiendo que tampoco lo tendrás

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: controlado igual tú sí, Juan Carlos, la parte de gestión de costes, de poder tener bien atomizado los. ¿Qué partes de la infraestructura genera, qué costes? ¿Hasta qué punto? Desconozco cómo se hace en Azure porque nunca me ha tocado hacer los en Azure,

**Juan Carlos Basurto Davila**: Sí.

**Miguel Traspuesto**: pero hasta qué punto llegáis en el control de costes de toda la parte de Azure.

**Juan Carlos Basurto Davila**: Bueno, aparte del control que se tiene, porque Databricks, bueno, pensando en Databricks de momento, no solamente hablando por Databricks y Gasure. Por un lado, Databricks te da en el management console, te da un, digamos, un breakdown de los costes. ¿Que tienes por workspace? Pero además de eso, también tenemos informes que nos facilita infraestructura de cuánto por recurso se gasta a nivel diario. Entonces.

**Miguel Traspuesto**: Por recurso de infraestructura, vale, o sea, podríais llegar ahora mismo. Lo que tenéis es que podríais llegar, por ejemplo, a cuánto ha sido el coste de acceso a los datos. de. De una tabla concreta de la capa gold. O no llega tan fino.

**Juan Carlos Basurto Davila**: Y lo que pasa es que para acceder a los datos tienes 2 componentes, uno que es la ejecución del cluster o del SQL Warehouse y el otro es el tiempo de almacenamiento que cuesta.

**Miguel Traspuesto**: Sí.

**Juan Carlos Basurto Davila**: Por no, entonces digamos que lo podríamos calcular, pero más pesado está para nosotros y la razón por la cual estamos aquí nosotros es porque ese tiempo, ese costo del tiempo de que el cluster esté levantado, es costoso. Porque esto viene por los costos data brix como tal, mucho más que los datos per se que almacenamiento, quiero decir.

**Miguel Traspuesto**: Sí, pero es la pregunta no iba más por el hecho de que es más costoso, es más por el hecho de la granularidad que tenéis de poder hacer el costo de las cosas.

**Juan Carlos Basurto Davila**: Yeah.

**Miguel Traspuesto**: Porque yo me imagino que al final data brix no dejará de ser una instancia levantada 247. Por eso el tiempo de que además no sea

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: una instancia pequeña. Por eso el tiempo de tener levantada al final es lo que más costes generará y por eso una solución que es serverless, como puede ser BigQuery, por ejemplo. Que al final es pago por uso, puede que sea más interesante, pero o sea,

**Juan Carlos Basurto Davila**: No.

**Miguel Traspuesto**: no iba por ahí mi pregunta, eso mi pregunta era más,

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: eso granularidad de acceso a reportes de coste.

**Juan Carlos Basurto Davila**: Aquí yo quisiera también, , no sé si Ana Belén, que veo que ha vuelto, también quiere mencionar algo, nos estás, está ahí Ana Belén,

**Miguel Traspuesto**: Really?

**Juan Carlos Basurto Davila**: pero es que esto igual y para plataforma es algo que entiendo que te gustaría verlo, no también el.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí, claro, aquí tenemos que ver junto con infraestructura el enfoque Finops vale que se va a plantear en la Landinson y qué parte de ese Finops podemos consumir desde la parte de data para saber la granularidad de a nivel a máximo nivel de granularidad posible. Los costes que están suponiendo en los procesos en la plataforma Google, entre otras cosas porque ya salió en el kickoff, que uno de los temas que interesa es tener esa comparativa entre los costes actuales de Data Bridge con respecto a los costes que potencialmente se van a tener en Google para ver si sale el business case.

**Miguel Traspuesto**: Y esto para que lo sepas.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Entonces. Sí.

**Miguel Traspuesto**: Sí, dime.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Entonces, sí, nos gustaría saber qué nivel de granularidad se puede conseguir en Google.

**Miguel Traspuesto**: Vale, para que lo sepas de forma nativa, vamos a decir sin hacer nada. Google tiene desglose de costes por SKU, es decir, cada servicio que proporciona tiene unas líneas de coste, unos conceptos que son lo que se llaman los SKUs, que al final tienen pues precio por unidad de medida, pues precio por hora, precio por tamaño, precio por no sé qué. Se multiplica y palante, pero luego tú lo puedes afinar más haciendo una tarea adicional, que es añadir etiquetas, añadir label. Tú le puedes añadir una dentro de BigQuery, vale, tú le puedes añadir una etiqueta a un dataset específico, por ejemplo, y dentro de los SKUs de BigQuery, que pueden ser almacenamiento, análisis. Visware ML ta ta ta dentro de todos los SKUs que tienes, luego puedes filtrar adicionalmente por esos esas labels, esas etiquetas que tú pones y llegar a afinar de vale, pues el dataset tal que tiene esta etiqueta. Me cuesta tanto con los SKUs que, o sea, las líneas de facturas, los conceptos de facturación que tiene Google.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Vale en la.

**Miguel Traspuesto**: Vale, y luego ya adicionalmente se pueden hacer extras, creo que incluso para llegar hasta. Gasto de usuario, es decir, el gasto que te genera una persona por estar tirando queries o dentro de BigQuery. Creo que se podría llegar hasta ello. Nunca me ha hecho falta hacerlo,

**Jose Antonio PILARTES**: Sí, sí, esas.

**Miguel Traspuesto**: pero creo que se podría llegar.

**Jose Antonio PILARTES**: Sí, esto sí se puede hacer.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Vale, pues eso lo necesitaremos en la nueva plataforma, es decir, cuando se implemente el desarrollo de migración de lo que hay ahora mismo en Databrix, tendremos que identificar ya desde el punto de vista de arquitectura qué etiquetas hay que incorporar para que el desarrollo las contemple y así poder

**Miguel Traspuesto**: Mhm.

**Ana Bel&#233;n de la Morena &#193;lvarez**: hacer un. Una monitorización fina de los consumos que se hacen. Entonces, ahí, cuando levantéis funcionalmente el alcance del de los componentes de apuestas, tendremos que ver conjuntamente qué etiquetas tenemos que crear o qué etiquetas tenéis que crear. Y el estándar de etiquetado que tenemos que implementar en futuros desarrollos.

**Miguel Traspuesto**: Sí, esto lo bueno, lo hablaréis, lo hablaremos con la parte de infraestructura para el día que empiecen a montar cosillas,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Claro.

**Miguel Traspuesto**: que ya las vayan montando con el identiquetado bien formal. Vale, perfecto,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Eso es, sí, muy importante eso. De hecho, entiendo que todo este tema de etiquetado

**Miguel Traspuesto**: pero ya te digo.

**Ana Bel&#233;n de la Morena &#193;lvarez**: forma parte de la va a formar parte de la estrategia FINOPS, que se tendrá que acordar conjuntamente con la gente de Infra, no en la Landing Zone. Entiendo.

**Miguel Traspuesto**: Correcto. Correcto, correcto, sí. Y luego, para que lo sepas,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Miguel Traspuesto**: también dentro de CCP tienes ya como una especie de reporting del billing por defecto, pero ese billing se puede exportar a un Data Studio, que digamos que es el paralelo de Power

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Miguel Traspuesto**: BI. Dentro de Google, muy entre comillas, que hay más cosillas,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Miguel Traspuesto**: pero tú puedes montarte un Data Studio para visualizar el tema de costes más enfocado a tus necesidades, no lo que es la herramienta de reporte de costes de por defecto de GCP.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Vale, mhm.

**Miguel Traspuesto**: Vale, dicho lo cuadro.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Vale, cierto.

**Miguel Traspuesto**: Metiéndonos ya en tema de datos, pregunta general al margen de todas las que ponen aquí, vale, pero pregunta general. ¿Cuánta documentación existe alrededor de la parte de datos, llegando a arquitectura de diagramas de arquitectura, ERDS a nivel de columnas, tablas, etcétera? Fuentes, que fuentes que está el Excel que está preparando Pablo, , pero eso todo lo que es arquitectura de datos. Tanto de capa origen como de las capas de la parte de medallón. ¿A qué nivel? ¿A qué nivel hay actualmente?

**Pablo Martinez Arag&#243;n**: Ajá.

**Miguel Traspuesto**: Básicamente, para que enfoqueis la respuesta, esta pregunta va para que todas estas que pueden aquí de conectividad, de arquitectura, de datos, de conexiones con el origen, si es por JDBC, bla, bla, bla, bla, toda esta parte.

**Pablo Martinez Arag&#243;n**: Mhm.

**Miguel Traspuesto**: Si hay documentación al respecto o escudriñando el código, es como vamos a ver, conexiones con origen, estructuras de datos, todo el flujo de desde bronce hasta gol. ¿Cómo va cambiando, qué parte está en bronce, qué parte está en Silver, qué parte está en gol? Etcétera, etcétera. La pregunta va por ahí, si nos vamos a tener que fiar 100 * 100% del código o o sea 100 * 100% y únicamente del código o si existe ya diagramas y cosas ya hechas.

**Pablo Martinez Arag&#243;n**: No, de la de todo el proyecto de la no tenemos. Bien, entonces.

**Miguel Traspuesto**: Vale, y de la parte y de los orígenes de los diferentes SQL Servers, el Oracle, las APIs que consumáis, etcétera.

**Pablo Martinez Arag&#243;n**: De los orígenes se puede pasar cuando dije yo del listado de bueno, es decir, sería montado la tipología de datos. Eso sí, te lo puedo pasar.

**Miguel Traspuesto**: Hello.

**Pablo Martinez Arag&#243;n**: Es parte que estoy haciendo, vale, pero lo que te puedo decir es la definición de las columnas. Vale, o sea, ahí no vale, es decir,

**Miguel Traspuesto**: Vale. Bye.

**Pablo Martinez Arag&#243;n**: yo te voy a sacar la información que hay a nivel SQL. Vale, de todo lo que son a máximos, pues yo es un poco bruto y te voy a sacar la información de todo el eje de los orígenes, vale a nivel tabla, columna, tipología, data. Vale, hasta yo creo que llegarás bastante bien.

**Miguel Traspuesto**: Okay.

**Pablo Martinez Arag&#243;n**: De todo esto, no todas las tablas se utilizan,

**Miguel Traspuesto**: Vale.

**Pablo Martinez Arag&#243;n**: obviamente, vale, pero en país a mayores, entonces yo lo he recuperado toda esta

**Miguel Traspuesto**: Sí, sí, sí.

**Pablo Martinez Arag&#243;n**: función, que lo voy a subir ahora sino al Teams, este que tenemos como. Colaborativo, vale, os lo subo y empezáis a echar un ojo. Vale, son todas las tablas y ahora ahí

**Miguel Traspuesto**: Hey, sí, Pat.

**Pablo Martinez Arag&#243;n**: intentaré sacaros en otra pestañita vale lo que se está utilizando. Vale, a nivel ecosistema de la tablitos, vale, es más sencillo.

**Miguel Traspuesto**: vale. Vale.

**Pablo Martinez Arag&#243;n**: Tenéis todo la información y de ahí ya sabéis básicamente qué se usa. No todas las tablas de turisas. Si tenemos 40 tablas, obviamente no replicamos las 40, replicaremos las que son necesarias para

**Miguel Traspuesto**: P.

**Pablo Martinez Arag&#243;n**: el ámbito.

**Miguel Traspuesto**: Sí, eso es, o sea, cuando te dije todo lo que pudieras,

**Pablo Martinez Arag&#243;n**: I.

**Miguel Traspuesto**: pues oye, si no tienes mucha molestia, pues sí, si no, pues vamos a lo que a lo que se necesita y ya está, no tiene más.

**Pablo Martinez Arag&#243;n**: Vale.

**Miguel Traspuesto**: Vale, entiendo que de dime.

**Juan Carlos Basurto Davila**: Es que hay cosas, perdón, estaba hablando solamente de decir que es que hay cosas que definitivamente las vamos a tener que pasar, o sea, documentar porque es básico, como los orígenes y otras cuestiones, no. O sea, creo que eso sí sería. Hay otras donde lo mejor quizás es darles acceso para que puedan abrir un poquito esa caja y ver. ¿Qué es lo que hay adentro como el código de que está en de box, no?

**Miguel Traspuesto**: Sí, por ejemplo, o sea, una cosa que podemos hacer, si que veo que no está, pero el típico diagramita RD de estas fuentes de origen van construyendo estas tablas intermedias, como se relacionan entre sí, etcétera. Eso nosotros lo podemos construir, vale, a partir de del código que hay ahora mismo. O sea, hay cosas que vamos a ir haciendo, o sea, eso no hay problema. Y lo bueno que tiene esto de los assessment es que todo lo que vayamos haciendo al final es valor que aportamos a vosotros, os lo damos y a vosotros haréis lo que lo que os parezca conveniente.

**Juan Carlos Basurto Davila**: No.

**Miguel Traspuesto**: Vale. Dicho lo cual. Ya hablando de parte de datos y metiéndonos a tema candente en este en estos últimos años, partes de machine learning de IA, que supongo que para vosotros es súper importante. ¿Qué tipo de? ¿O qué intentos de funcionalidades habéis explorado dentro de machine learning con vuestros datos?

**Juan Carlos Basurto Davila**: Esto cae un poco más sobre Dani Casu, que no se encuentra ahora en esta llamada.

**Ignacio Varcaro**: Yes.

**Juan Carlos Basurto Davila**: Sin embargo, sí que utilizan en su área dentro de data que se llama analítica avanzada, lo que es entrenamiento de modelos. Detección de anomalías y, de hecho, informes también que sirven a negocio y también, bueno, proyectos varios, pues que también está involucrado. Hemos discutido de hecho con él, hemos conversado el hecho de entender cómo podría él aprovechar Vertex. Con toda su gama de su potencial e incluso a nivel agéntico, en términos generales dentro de data, nos gustaría entender también cómo nos ayudaría y cómo Gemini también podría ayudar, que he visto algunas cosas muy interesantes que se hacen ahora en,

**Miguel Traspuesto**: Seriously.

**Juan Carlos Basurto Davila**: por ejemplo, armar. Pipelines en Dataflow solamente describiendo lo que necesitas, lo cual me parece una pasada. Pero bueno, respondiendo a tu pregunta, Databricks principalmente con anterioridad, aunque ya no mucho Azure Machine Learning, pero realmente ahora principalmente Azure Databricks.

**Miguel Traspuesto**: ¿Vale, y tienes contexto? ¿Sabes de modelos predictivos que ya se hayan usado en, o sea, que hayáis intentado usar para algunos casos concretos?

**Juan Carlos Basurto Davila**: No tengo el detalle, pero definitivamente lo podemos podemos conseguir esos.

**Miguel Traspuesto**: Vale. Vale, y dentro de la parte agéntica y conversacional, ¿hay alguna? Explotación de los datos que creáis que es súper interesante para vosotros dentro de lo que es más eso conversacional, más de. De que Gemini, junto con tus datos, sea capaz de hacerte cosas, no tanto predictivo de, pues mira, mañana va a haber un partido del Madrid y

**Juan Carlos Basurto Davila**: Sí.

**Miguel Traspuesto**: va a ganar, que siempre gana.

**Juan Carlos Basurto Davila**: Sí, entiendo, sí, lo entiendo. Decir que nos interesa eso, Ana Belén, no sé si no nos interesa ver cómo.

**Miguel Traspuesto**: No, el hecho de que se os interese, no el hecho de que os interese, sino si ya habéis hecho algunas pruebas que no tiene puede ser con Yemini,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Yeah.

**Juan Carlos Basurto Davila**: Ah, no.

**Miguel Traspuesto**: con GPT, con Claude, con Copilot, con.

**Juan Carlos Basurto Davila**: No, bueno, sí, eso sí, eso sí, sí tenemos.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí, tenemos, tenemos tanto un chat dentro de un aplicativo transaccional como también se está utilizando Copilot sobre Power Bi. Y si estamos interesados en implementación de agentes que cojan nuestra base de datos de conocimiento, vale para que no solamente nos. Informen o nos asistan, sino que también nos recomienden. Vale, de hecho, tenemos un sistema donde se están,

**Miguel Traspuesto**: Vale, y ya.

**Ana Bel&#233;n de la Morena &#193;lvarez**: se tienen ese tipo de aspiracionales y probablemente en el 2027 se implementen. El equipo de analítica avanzada ya está en ello.

**Miguel Traspuesto**: Vale, o sea, que ya veis el peso.

**Juan Carlos Basurto Davila**: Aquí solo quiero agregar.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Y está muy interesado el equipo de analítica avanzada en tener una especie de prueba de concepto de las capacidades que da Google para ver en qué medida responde asus requerimientos, en primera instancia y en segunda instancia, ver qué coste habría de migrar lo que se tienen. Lo que se tiene a día de hoy al a la posible nueva plataforma en Google.

**Miguel Traspuesto**: No.

**Juan Carlos Basurto Davila**: Solo quiero agregar que hoy por hoy utilizamos foundry para conectar con agentes y desarrollamos, pues, los agentes contenerizados, o sea, en contenedores, landgraph y todo de la historia. Entonces es nos gustaría entender cómo conectar de la misma manera, no armar a la gente, digamos, con.

**Miguel Traspuesto**: Vale.

**Juan Carlos Basurto Davila**: Cine programáticamente, vale.

**Miguel Traspuesto**: Sí, entiendo, entiendo, Ana, una cosa, si tienes información de qué tipo de

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Miguel Traspuesto**: cosas tenéis ya montadas, que os interesa ver la capacidad que tiene Google para comparar, lo podemos incluir dentro de este

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Miguel Traspuesto**: discovery y así para futuro.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí, por supuesto.

**Miguel Traspuesto**: Pues ya está ahí descrito, sabes lo que Discovery ya está hecho y si alguna vez llega el momento de hacer esa prueba de concepto, pues mira,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí.

**Miguel Traspuesto**: la información ya está recopilada.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí, organizamos una reunión monográfica con Dani y su equipo. Bueno, él ya decide y que os ponga en contexto

**Juan Carlos Basurto Davila**: Sí.

**Miguel Traspuesto**: Yes.

**Ana Bel&#233;n de la Morena &#193;lvarez**: de todos los algoritmos y todos los modelos que tienen ya implementados y todos los que tienen en backlog también. ¿Y qué tecnologías se están usando?

**Miguel Traspuesto**: Vale.

**Ana Bel&#233;n de la Morena &#193;lvarez**: ¿Qué tipo de?

**Miguel Traspuesto**: Yeah.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Alcoholimia están utilizando, etcétera, etcétera.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Vale, pues si queréis, chicos.

**Ignacio Varcaro**: quería hacer una pregunta te quería hacer una pregunta Miguel cuando cuando indagas

**Juan Carlos Basurto Davila**: Estamos sobre el tiempo.

**Miguel Traspuesto**: Por mí. Dime.

**Ignacio Varcaro**: tanto por los algoritmos que tenemos utilizados nosotros en la actualidad en

**Miguel Traspuesto**: Thank you. A ver.

**Ignacio Varcaro**: los datos y tal es por por tenerlo en cuenta a la hora de estructurar los datos

**Miguel Traspuesto**: Pero es como que.

**Ignacio Varcaro**: por una especie de como lo que es el One hoting coding o algo así para

**Ana Bel&#233;n de la Morena &#193;lvarez**: Hola, buenas tardes, ¿qué tal?

**Ignacio Varcaro**: estructurarlos de una manera

**Miguel Traspuesto**: De momento.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Thank you.

**Miguel Traspuesto**: De momento es porque es lo que me toca hacer como parte de la segment dentro de

**Ana Bel&#233;n de la Morena &#193;lvarez**: Thank you. Nada, disculpa, me quería un familiar.

**Miguel Traspuesto**: este discovery. Entonces está haciendo el proyecto para

**Juan Carlos Basurto Davila**: Yeah.

**Ignacio Varcaro**: vale.

**Miguel Traspuesto**: en un futuro, si una fase 23414 interviene algo de

**Ana Bel&#233;n de la Morena &#193;lvarez**: Estas son las que me gustan.

**Miguel Traspuesto**: modelos que se tenga en cuenta está tanto pruebas que ya habéis hecho como

**Juan Carlos Basurto Davila**: Mhm.

**Ignacio Varcaro**: Got him.

**Miguel Traspuesto**: funcionalidad que ya tenéis hecha para luego pensar el. ¿Cómo vamos a organizar datos de cara a que ese, pues yo que sé, esa red neuronal, ese Random Forest, ese X, sea capaz de consumir el dato? De momento,

**Ignacio Varcaro**: Sí.

**Miguel Traspuesto**: ahora mismo es información por tener información de cara a que en un futuro

**Ignacio Varcaro**: Vale.

**Miguel Traspuesto**: esa información la tengamos ya un poco masticada para esto.

**Juan Carlos Basurto Davila**: Alright.

**Miguel Traspuesto**: año conceptual lo tendremos en cuenta lógicamente dentro de lo que es

**Ignacio Varcaro**: Claro.

**Miguel Traspuesto**: implementación de este proyecto de vamos a mover todos los Jobs a Dataproc, etcétera, siendo que está basado en la en el concepto de Lift Francis, no vamos a poder cambiar estructuras, o sea, lo que hay es lo que hay.

**Ignacio Varcaro**: Claro.

**Juan Carlos Basurto Davila**: Quiero, yo sé que estamos sobre el tiempo. Lo único que quiero decir es estas 2

**Miguel Traspuesto**: ¿Sabes?

**Ignacio Varcaro**: Hola.

**Miguel Traspuesto**: Sí.

**Juan Carlos Basurto Davila**: actividades. Creo que podríamos ya. Bueno, de hecho, el listado de orígenes, Pablo incluye la dirección, quiero decir, del de las de los orígenes como tal. que lo. Puede pasar Pablo y luego cuando ya tengan usuario. Podemos empezar a darles ya accesos, por ejemplo, a Debox o Data Brix. Aquí he hecho una listilla. Lamentablemente Pablo tiene control sobre

**Miguel Traspuesto**: No.

**Juan Carlos Basurto Davila**: muchas de estas cosas. Entonces, bueno, acceso a modo lectura,

**Miguel Traspuesto**: Look, I see.

**Juan Carlos Basurto Davila**: pues obviamente para que puedan puedan puedan revisar esto. Yo me encargo, por ejemplo, parte de Data Brix, o meterlos dentro de un grupo ahí de entra ID que les permita tener este acceso automáticamente. En la tabla de box, vale.

**Miguel Traspuesto**: El proyecto. Vale, perfecto.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Un par de temas. Un par de temas, si me permitís, lo hemos estado comentando esta mañana Pablo y yo. Todo lo que es el desarrollo de apuestas que hay sobre Databricks en la capa Browns y la capa Silver se ha basado o se ha apoyado en un framework de desarrollo sobre Databricks sobre Pablo Spark que

**Miguel Traspuesto**: That's the IT IT. IT. IT.

**Ana Bel&#233;n de la Morena &#193;lvarez**: tenemos. Entonces, sí sería interesante evaluar en qué medida ese framework lo podemos trasladar a Google y seguir utilizándolo de cara a

**Miguel Traspuesto**: Chen.

**Ana Bel&#233;n de la Morena &#193;lvarez**: estandarizar los desarrollos. Vale, entonces ahí probablemente sea

**Miguel Traspuesto**: Seleccionado.

**Juan Carlos Basurto Davila**: Mhm.

**Ana Bel&#233;n de la Morena &#193;lvarez**: interesante que os hagamos una presentación del framework. Que se ha utilizado en gran medida en la migración a Data Brisk de apuestas y que

**Juan Carlos Basurto Davila**: No.

**Ana Bel&#233;n de la Morena &#193;lvarez**: se está utilizando en la idea es que se utilicen todos los nuevos proyectos que

**Miguel Traspuesto**: That was the mic address?

**Ana Bel&#233;n de la Morena &#193;lvarez**: se estén implementando sobre Data Brisk porque formaban parte de la hoja de ruta de este año. ¿Vale, entonces eso? Permite estandarizar desarrollos, lo cual, por un lado, va a garantizar el que ciertas funcionalidades no se repitan en todos los desarrollos y, por otro lado, garanticemos que todos se implementan bajo los mismos estándares, lo cual reducirá costes de mantenimiento

**Miguel Traspuesto**: Carmen. I'm sure, I'm just seems getting that beans.

**Ana Bel&#233;n de la Morena &#193;lvarez**: posterior, evita curva de aprendizaje, etcétera, etcétera.

**Juan Carlos Basurto Davila**: Aquí.

**Miguel Traspuesto**: Estaban. Y luego además no.

**Juan Carlos Basurto Davila**: Que hay un reto especial que este framework está pensado para persistir ye ingestar datos y está optimizado para Databricks. Ya el resto del código, ¿cómo lo maneja a nivel de DataFrame de Paispark? Es lo mismo,

**Miguel Traspuesto**: A.

**Juan Carlos Basurto Davila**: pero evidentemente yo creo que va a haber que hacerle un retoque a eso porque.

**Miguel Traspuesto**: That's your in-foglogram is the same thing.

**Juan Carlos Basurto Davila**: Mucho de esto tiene casualmente, digamos, funciones de país para pues orientado también otras a Databricks, ¿no?

**Miguel Traspuesto**: O sea, tengo ese tipo, pero de que, pero sea que parece.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Sí, pero en caso de que eso ocurra, sí tendremos nosotros tendremos que dotar vale de a un equipo que se encargue del mantenimiento y de la evolución de ese

**Juan Carlos Basurto Davila**: Session.

**Ana Bel&#233;n de la Morena &#193;lvarez**: framework, más allá de lo que es el consumo que se

**Juan Carlos Basurto Davila**: Total, total.

**Ana Bel&#233;n de la Morena &#193;lvarez**: haga por parte de los equipos de desarrollo. van.

**Juan Carlos Basurto Davila**: Go to. Ya mencionando que no podemos simplemente agarrar, ponerlo acá y ya no, y va a funcionar. No vamos, encendemos el switch y va a funcionar porque evidentemente no es el caso para persistencia especialmente, ¿no?

**Ana Bel&#233;n de la Morena &#193;lvarez**: Pero bueno, si se tiene que modificar, se tiene que modificar las funciones de

**Juan Carlos Basurto Davila**: Yeah. Okay.

**Ana Bel&#233;n de la Morena &#193;lvarez**: persistencia en concreto de cambiar una sintaxis por otra,

**Juan Carlos Basurto Davila**: Total.

**Ana Bel&#233;n de la Morena &#193;lvarez**: pero en teoría eso se debería ser factible con poco esfuerzo, por decirlo de alguna forma. Entonces ahí, si queréis, podemos intentar organizar. Para primeros de la semana que viene, o incluso el a lo mejor incluso el viernes, a lo mejor es un poco precipitado, pero si no, el lunes intentamos cerrar una sesión donde las personas que ahora mismo están evolucionando ese framework, vale,

**Miguel Traspuesto**: Sí, pero yo.

**Ana Bel&#233;n de la Morena &#193;lvarez**: aunque ya tiene poca evolución, más que nada la están consumiendo. Os la os lo puedan mostrar y que lo tengáis en mente de cara a la nueva

**Miguel Traspuesto**: Cristo.

**Ana Bel&#233;n de la Morena &#193;lvarez**: plataforma de datos.

**Miguel Traspuesto**: Vale, solo por resumir, para ir tapando, que imagino que estáis ocupados.

**Juan Carlos Basurto Davila**: Yeah.

**Miguel Traspuesto**: Han salido aquí 2 sesiones que es con la parte de IA, esta última del framework y luego, adicionalmente, Juan Carlos,

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm. Mhm.

**Miguel Traspuesto**: para que lo sepas, tenemos otra necesaria para terminar el último bloque. De conversación de la de las preguntas que estamos siguiendo, vale, entonces tenemos 3 horitas pendientes de las que vamos a estar hablando y viéndonos las caras. Por lo menos.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Mhm.

**Juan Carlos Basurto Davila**: No me molesto.

**Miguel Traspuesto**: No.

**Juan Carlos Basurto Davila**: No molestes, está bien.

**Miguel Traspuesto**: ¿Y Ana, ibas a decir 2 cosas?

**Ana Bel&#233;n de la Morena &#193;lvarez**: Yo el viernes sí, yo el viernes me voy a dedicar 100 * 100% a esta a este proyecto. Entonces yo por mi parte disponibilidad y a partir de la semana que viene también. Entonces ahí cuantas más reuniones mejor

**Miguel Traspuesto**: Pero no es una buena. Aquí.

**Ana Bel&#233;n de la Morena &#193;lvarez**: porque más podréis adelantar vosotros. La segunda cosa.

**Miguel Traspuesto**: A ver. Bueno.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Estuve hablando ayer con María Dávila, ya habló con Urbano por respecto a lo que

**Miguel Traspuesto**: Es. Mapas.

**Ana Bel&#233;n de la Morena &#193;lvarez**: es el yira. Tenemos que asegurar sincronización entre el yira nuestro y el yira vuestro y muy importante que lo comenté en el kickoff y que lo hablamos en la primera sesión. Necesitamos el listado. El Excel con los entregables vale para en base a ese Excel, nosotros elaborar la matriz RACI de quién es responsable de elaborar, validar, revisar cada uno de los entregables y la fecha estimada de recepción, porque tenemos que terminar de cerrar el definition of ready y el definition of down. De las principales épicas que se definan en el gira.

**Miguel Traspuesto**: Te gusta.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Y necesitamos nosotros internamente organizarnos, o sea,

**Miguel Traspuesto**: Vale dentro del.

**Ana Bel&#233;n de la Morena &#193;lvarez**: saber que si tenemos que validar un documento,

**Miguel Traspuesto**: Sí. Pues no.

**Ana Bel&#233;n de la Morena &#193;lvarez**: saber más o menos cuánto lo vamos a recibir y cuánto tiempo estimamos que va

**Miguel Traspuesto**: Pero no.

**Ana Bel&#233;n de la Morena &#193;lvarez**: a llevar la validación para podernos también nosotros bloquear.

**Miguel Traspuesto**: Vale, sí, de eso os mandó, entiendo que sí, os mandó Urbano el la presentación del Geekov, ¿no?

**Ana Bel&#233;n de la Morena &#193;lvarez**: La presentación sí, pero quedamos el lunes en que

**Juan Carlos Basurto Davila**: Sí.

**Miguel Traspuesto**: Vale.

**Ana Bel&#233;n de la Morena &#193;lvarez**: elaboraríais un una matriz con todas las con todos los entregables,

**Miguel Traspuesto**: Yeah. Vale.

**Ana Bel&#233;n de la Morena &#193;lvarez**: la fecha estimada de entrega que tenéis, que además la tendremos que trasladar a

**Miguel Traspuesto**: Okay.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Gira para revisar que no nos falta ningún entregable o que a lo mejor un entregable

**Miguel Traspuesto**: Sí, sí, sí.

**Ana Bel&#233;n de la Morena &#193;lvarez**: lo tenemos que explicar en varios documentos por la envergadura que puede

**Miguel Traspuesto**: Okay.

**Ana Bel&#233;n de la Morena &#193;lvarez**: suponer. Y adicional a eso, que vosotros sepáis.

**Miguel Traspuesto**: Yes.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Es quien tiene que estar informado desentregable,

**Miguel Traspuesto**: Yes.

**Ana Bel&#233;n de la Morena &#193;lvarez**: quien tiene que ser consultado, quien es responsable de aprobar y quien

**Miguel Traspuesto**: Can you?

**Juan Carlos Basurto Davila**: Mhm.

**Ana Bel&#233;n de la Morena &#193;lvarez**: es responsable de que ese entregable dentro de Ecoderes se tenga.

**Miguel Traspuesto**: Gracias.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Correcto, sí, vale.

**Juan Carlos Basurto Davila**: ¿Pero tengo que ir a la otra red, pero cuándo será la próxima vez que nos vemos viernes está bien o?

**Miguel Traspuesto**: Yo, si queréis viernes, así intentamos solventar de aquí a mañana los problemas que tiene el resto del equipo para entrar, así ya van a poder ver sesiones de las sesiones grabadas, las transcripciones, etcétera. Podemos empezar a trastear con vuestra vuestro entorno y además, si ya hasta me das a nos das acceso a la

**Juan Carlos Basurto Davila**: Vale, perfecto.

**Miguel Traspuesto**: parte de box y tal para poder ver. Lo que hay detrás entre bambalinas, pues tiempo que ganamos para poder descubrir cosas antes de la siguiente sesión.

**Juan Carlos Basurto Davila**: Vale, perfecto. lo.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Más allá, más allá de la sesión del viernes, el viernes sí sería interesante que adicional planificásemos ya la semana que

**Miguel Traspuesto**: Casey.

**Ana Bel&#233;n de la Morena &#193;lvarez**: viene.

**Miguel Traspuesto**: Algún tipo de opción, digamos debería en el punto.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Vale exactamente cuáles son los objetivos que tenemos para la semana que viene, qué reuniones tenemos que convocar y a quién tenemos que invitar y cuáles son

**Miguel Traspuesto**: Y de hecho, lo que pasa.

**Ana Bel&#233;n de la Morena &#193;lvarez**: las expectativas de la reunión. Y adicional, hay que dile al Urbano que tiene que empezar a montar los órganos de seguimiento.

**Miguel Traspuesto**: Vale.

**Juan Carlos Basurto Davila**: Estaría bien de 11 a 12, perdón.

**Miguel Traspuesto**: Yo sí.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Por mi parte, sí.

**Juan Carlos Basurto Davila**: But blame.

**Miguel Traspuesto**: Y sí, como que no me.

**Juan Carlos Basurto Davila**: Vale, que no, que no puede. Qué pena porque no estuvo en esta reunión,

**Jose Antonio PILARTES**: Por mí también.

**Juan Carlos Basurto Davila**: así que le va a tocar mover esos problemas. Vale, y a todo limpiando.

**Ignacio Varcaro**: No.

**Miguel Traspuesto**: What is?

**Ignacio Varcaro**: Yo, Juan Carlos, no voy a estar, vale, te acordate que te que tenías hoy ahora.

**Miguel Traspuesto**: Sexbox hablemos de la tierra y el único es.

**Juan Carlos Basurto Davila**: sí, no te preocupes. Bye bye.

**Ana Bel&#233;n de la Morena &#193;lvarez**: La grabamos, no obstante, Ignacio, te toca el fin de semana vernos.

**Juan Carlos Basurto Davila**: Sí, sin problema y después la revisamos. Listo, gracias.

**Ignacio Varcaro**: Hi.

**Miguel Traspuesto**: Entonces, pues nada, chicos, fácil, buena tarde. No, hasta luego, chao.

**Ana Bel&#233;n de la Morena &#193;lvarez**: Hasta luego, gracias, hasta luego, gracias, hasta luego.

**Ignacio Varcaro**: Vale.

**Juan Carlos Basurto Davila**: Hasta luego, buenas noches. Chao, chao.

**Anderson Ram&#237;rez Celis**: Gracias.

**Miguel Traspuesto**: Está bien.

**Angel PAZ**: There's starting with a star.
