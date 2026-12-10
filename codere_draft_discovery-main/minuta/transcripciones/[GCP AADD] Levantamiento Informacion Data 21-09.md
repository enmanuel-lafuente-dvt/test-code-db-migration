# [GCP AADD] Levantamiento Informacion Data 21-09 - Transcripción

**Miguel Traspuesto**: tenemos acceso a la cuenta de codere eh si nos podéis hacer un un House tour un tour dentro de de lo que es vuestro azul en la parte de donde tenéis cada cosa donde poder entrar etcétera para así nosotros verificar uno que tenemos acceso y dos ver cómo lo tenéis montado no sé si forma parte de la presentación que vamos a hacer ahora pero si nos sobra tiempo después Igual estaría bien si podéis un una breve explicación de todo.

**Juan Carlos Basurto Davila**: Vale, sí, vamos, vamos a ir revisando esto por capas

**Miguel Traspuesto**: Luis. Especial.

**Juan Carlos Basurto Davila**: primero, segundo, claro, me voy a adelantar un poquito, pero sí que hemos ya que tienen los correos de Codere, ya he enviado la solicitud para que los agregue a un grupo de entra ID. Que les permite tener acceso a Devox y también a Databricks. Devox, por un lado, para que puedan ver la parte de el código que sé que ya lo tienen y que les da una buena idea sobre lo que hay de Databricks, pero también, bueno, si sé que se ha hecho algún cambio, pues que lo. ¿Que lo pueden revisar, vale? Y luego data bricks para poder ver ya los pipelines cómo ejecutan, cómo de qué van, pero. Complementario a eso sí que nos ha parecido importante hablar acerca de apuestas deportivas en Codere en general. Vale, porque si bien es cierto, tienen el código, necesitamos también entender el contexto. Ok, entonces un poco para revisar qué es lo que hemos hecho y aquí he dejado una línea al final para ver qué es lo que podría estar faltando. Hemos ya creado usuarios, hemos creado ya. El grupo de Teams Pablo ha subido ya información del Excel con toda la parte de los orígenes y hoy vamos a hablar de esos orígenes y pintando todo ese proceso. Vale, hemos tenido reuniones preliminares donde hemos hablado de los objetivos, casos de uso, alcance. y. Ahora lo que estoy haciendo, como les he dicho, es el acceso a Data Brix, aunque ustedes ya tienen ese código, estoy repitiendo un poco, pero esa era la intención de la primera diapositiva para ir contestándote y ahora la idea es hacer un deep de IV en apuestas deportivas, ¿vale? Y que lo vayamos, como les digo, pintando de a poco. He dejado 111 aquí en blanco a propósito, por si alguien tiene algo más que agregar dentro de este de la expectativa, al menos de este día o esta semana. Que me lo diga ahora o que calle para siempre.

**Miguel Traspuesto**: Solo por mencionar, yo soy de los que no se callas mucho,

**Juan Carlos Basurto Davila**: Yes.

**Miguel Traspuesto**: así que solo por mencionar. La semana pasada hablamos de 2 cosucas adicionales, que de hecho las preguntas que tu Ana creo, una, el framework este que estáis, no sé si desarrollando la tenéis desarrollado, no me acuerdo ahora para los desarrollos de Data que todo sea homogéneo. Que nos lo ibais a contar un poco, enseñar a ver cómo para ver que veamos cómo es. Y segundo, una sesión dedicada a la parte de I a que si no sé si está dentro de la planificación de estas diapositivas o conviene tenerlo aparte, pruebas que hayáis hecho de algunos casos ya de con machine learning o con unidad generativa, etcétera.

**Juan Carlos Basurto Davila**: Vale, la parte Ana Belén, no sé si quieres tu responso.

**Ana Belén de la Morena Álvarez**: Sí, si te parece la parte de framework, bueno, supongo que os comentarán en este deep dive cuál es la el estado del arte vale de los desarrollos. Pero bueno, hago un poquito de spoiler. La capa de carga de bronce y de Silver, si. Meto la pata, Pablo, me corriges o Juan Carlos de la parte de

**Pablo Martinez Aragón**: Sí.

**Ana Belén de la Morena Álvarez**: todo el desarrollo de Databricks, la carga de la capa bronce y de la capa Silver está de consumiendo del framework. Vale,

**Pablo Martinez Aragón**: Mhm.

**Ana Belén de la Morena Álvarez**: de forma que si se adapta el framework tendréis menos esfuerzos de adaptación. Del software a Google y la capa de silver staging, que es un poco la parte de transformación y goal no está, pero puede ser interesante evaluar por vuestra parte si haced los cambios oportunos para que consuma ese framework o reduce luego el coste de migración a Google. Y adición. Canal, a nosotros nos supondría también una optimización de costes posteriores de mantenimiento, vale, y de curva de aprendizaje por parte de los equipos y tal. A priori, A priori, nuestra recomendación es que la nueva plataforma de datos sobre Google se ajuste en framework de desarrollo, pero queremos ver en qué medida vosotros podéis evaluarnos ese framework. Analizar el coste de adaptación de ese framework a Google y y también el coste de migración de los procesos de Databricks que no están consumiendo el framework, el coste de que lo consuman. Ahí sí es importante. Yo creo que os lo compartamos. Os hagamos una presentación del framework porque el objetivo no es solamente que. Data apuestas deportivas está en Google, sino el objetivo es también sentar las

**Miguel Traspuesto**: Yeah.

**Ana Belén de la Morena Álvarez**: bases para una futura plataforma de datos sobre Google en la compañía. Entonces,

**Miguel Traspuesto**: Okay.

**Ana Belén de la Morena Álvarez**: teniendo en cuenta esos 2 objetivos, tenemos que tener una visión más global y más holística, que es un poquito lo que habéis estado intentando también en las sesiones de la semana pasada levantar. Vale, eso es lo que es la parte del framework y la parte de IA, si tengo pendiente organizar una reunión, una sesión de trabajo con el responsable de IA dentro de Codere, con Daniel Cassu. Y si te parece, Juan Carlos, lo ponemos aquí dentro de Toudous porque haremos todo lo posible para que sea esta semana, para no demorar ese levantamiento de necesidades y de estado del arte. En Codere.

**Miguel Traspuesto**: No, then.

**Ana Belén de la Morena Álvarez**: La parte del framework podemos organizar una reunión en la cual os la presente incluso el equipo que ha que ha diseñado y que ha implementado todo esto. Entonces,

**Miguel Traspuesto**: Mhm.

**Ana Belén de la Morena Álvarez**: aparte de compartiros documentación o como habéis comentado, podemos tener una sesión y que os lo expliquen in situ en caliente.

**Miguel Traspuesto**: Vale, sí, veo el tema del framework y adaptar la

**Juan Carlos Basurto Davila**: And.

**Miguel Traspuesto**: parte de silver staging, etcétera, y que todo vaya siguiendo la misma forma, ese mismo framework solo como apunte. Eso al final no deja de ser una tarea de

**Ana Belén de la Morena Álvarez**: Mhm. Hola.

**Miguel Traspuesto**: cambio de cómo está haciéndose el proceso actualmente para adaptar a ese framework. Entraría dentro de lo que es la planificación que os enseño. Urbano, la hace un par de semanitas en el kickoff, entraría dentro de esa fase 2 y habría que ver la posibilidad de adaptar a ese framework. A ese requerimiento de la fase 2 o ver si ese requerimiento de la fase 2 hay que cambiarle, porque claro, así hablo de conocimiento, porque no sé cómo está montada ese freecos, vale, pero.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: Me supongo que sea un framework de desarrollo hecho en Python, puede ser.

**Juan Carlos Basurto Davila**: Correcto, aquí quiero solamente quiero complementar

**Miguel Traspuesto**: Vale dentro de la fase.

**Juan Carlos Basurto Davila**: un poquito para dar más contexto sobre el framework, el por qué hay un framework. Vale, primero, como bien ha dicho Ana Belén, la idea es tener.

**Miguel Traspuesto**: De cuna.

**Juan Carlos Basurto Davila**: Este framework que nos permita respecto de este esfuerzo, digamos, este proyecto, esta parte de apuestas deportivas, tener una manera de hacer cuatro cosas: una. Estandarizar, unificar la manera en que desarrollamos o nuevas nuevos pipelines, no nuevo código hacia, pues no solo apuestas deportivas, sino cualquier tipo de pipeline para para

**Miguel Traspuesto**: Mhm.

**Juan Carlos Basurto Davila**: coder en data, no segundo, una forma de persistir. La data y de leer la data, que en este caso, como sabrás, está optimizada para Databreks. Entonces, claro, todas las transformaciones de País Park y aquí es más técnico este asunto, pero todas las transformaciones de País Park en principio no deberían cambiar porque es el mismo trato de Data France y más. Pero de ahí la forma distinta que yo veo que donde va a ocurrir aquí un poco es en la segunda, que es la persistencia y la lectura de datos, pero ya no está directamente con código data brix es persistencia ni un data lake per se, sino ahora BigQuery, ¿verdad? Y tercero en optimizaciones, que sí que hacemos muchas optimizaciones, pero de nuevo. Eso es código Data Brix, que si bien es cierto, tienen que haber optimizaciones para Big Query de alguna manera tener ese control. También es cierto de que no está en este momento. Direct no es un copy paste y ya funciona. Entonces esa parte ahí me falta una. Que es la parte de login, que en nuestro caso el framework también digamos que. Nos ayuda a abstraer un poco, o mejor dicho, simplificar un poco la creación del pipeline como tal y por dentro, pues con ciertas definiciones sobre los orígenes, sobre los sitios de persistencia, es fácil y también la parte de login nosotros enviar directamente, como te digo, a la parte del Unity Catalog para hacer la persistencia y lectura. Pero también a Grafana, que es lo que nosotros tenemos como digamos, vamos, plataforma de login, no de todos estos blogs, entonces hace.

**Ana Belén de la Morena Álvarez**: Sí, muy importante, muy monitorización, monitorización.

**Miguel Traspuesto**: Login, login de log. Vale, pensé que estabas hablando de login autenticación. Sí, vale.

**Juan Carlos Basurto Davila**: Login, Login, en serio.

**Ana Belén de la Morena Álvarez**: No, monitorización, esa es una parte muy relevante.

**Miguel Traspuesto**: Okay.

**Ana Belén de la Morena Álvarez**: La parte de monitorización, el framework es el que estandariza la

**Juan Carlos Basurto Davila**: Season.

**Ana Belén de la Morena Álvarez**: generación de todos esos logs y la persistencia para luego después su consumo mediante Grafana. Eso es muy relevante.

**Juan Carlos Basurto Davila**: Eso es.

**Miguel Traspuesto**: Vale.

**Juan Carlos Basurto Davila**: Y quiero agregar 1/5 capa que quizás esto es un poco más cancha de Ana Belén, me disculpas, pero es la parte de la calidad del dato que si bien es cierto, no es no. O sea, hay una parte que sí que la usa el framework, pero también la tenemos por fuera. Es entender cómo podemos utilizarlo para. ¿O dónde? ¿En qué partes nosotros podemos agregar esa parte de calidad del dato que sí que tiene que quedar bastante claro, no en el código, en lo que van a ir migrando de cómo podemos agregar esos controles? Ana Belén, corrígeme si es que estoy equivocado, pero esa también es la idea.

**Ana Belén de la Morena Álvarez**: Sí, no, totalmente de acuerdo. La parte de calidad del dato tenemos 2

**Juan Carlos Basurto Davila**: Sí.

**Ana Belén de la Morena Álvarez**: líneas de calidad, aquella calidad que directamente a través de la monitorización de las cargas se puede implementar, y eso es el framework, el que tiene todos esos estándares de calidad. Y luego habrá una parte de calidad que se circunscriba más a reglas de negocio. Que si bien está fuera del framework, tiene que estar muy relacionada con los estándares que tiene implementados el framework. Vale, porque en la medida de lo posible, esa parte que estaría fuera del framework, pero debería consumir el framework. Entonces esto es algo que iremos abordando progresivamente con vosotros, pero cuando implementemos. Reglas de conciliación para verificar que lo que está en Databricks coincide con lo que está en Google. Esas reglas de conciliación tienen que consumir de ese framework para poder automatizar las los controles de conciliación. Entonces eso es algo que también si no es esta semana a lo largo del siguiente sprint. Tendremos que compartir con vosotros porque será una de las posibles vías para automatizar las validaciones, de forma que he hecho una vez lo podéis aprovechar en las diferentes ciclos de validación que se puedan implementar.

**Miguel Traspuesto**: Sí, correcto, o sea, de hecho, es la gracia de usar un fin,

**Ana Belén de la Morena Álvarez**: Es eso también muy importante, Juan Carlos, la parte de calidad,

**Miguel Traspuesto**: al final estándarizar todo un poco.

**Ana Belén de la Morena Álvarez**: eso es muy importante, estandarizar para automatizar,

**Juan Carlos Basurto Davila**: Así es, sí, sí.

**Miguel Traspuesto**: But...

**Ana Belén de la Morena Álvarez**: también automatizar cualquier posible control o cualquier posible regla que se

**Miguel Traspuesto**: Okay.

**Ana Belén de la Morena Álvarez**: quiera revisar o validación.

**Miguel Traspuesto**: Vale, yo esto.

**Ana Belén de la Morena Álvarez**: Entonces, eso organizamos también una sesión monográfica para lo parte de calidad, vale del dato.

**Miguel Traspuesto**: Vale, esto es lo quería resaltar la parte del framework, sobre todo el lenguaje, o sea, lo de que está hecho en Python. Vamos,

**Juan Carlos Basurto Davila**: Python, sí.

**Miguel Traspuesto**: lo quería resaltar a todos, Urbano incluido a ti, porque hasta donde yo sé en la futurible fase 2 que ocurrirá después de este proyecto en algún momento, hasta donde yo sé. Se iba a hacer una optimización de los procesos que se han migrado a Dataproc en este proyecto usando Dataform. Dataform es un producto propio de Google para gestionar los pagones de datos. Vale, es, digamos, para si no lo conocéis, igual os suena más DBT. Digamos que Dataform es el DBT de Google. Vale,

**Juan Carlos Basurto Davila**: Hmm. Ya, eso.

**Miguel Traspuesto**: la única cosa es que Dataform está hecho con SQLX, es decir, con SQL potenciado con JavaScript. Es decir, cosas hechas con Python no las podríamos usar si fuese cosas de. De Python y Jose DBT sí que podríamos aprovechar algo. Y esto es importante porque si nos tenemos que adaptar a ese framework de desarrollo en Spark, o sea, en Python, que supongo que sea para Spark, , pues lógicamente esa fase 2 igual. No lo quiero decir muy alto, pero igual deja de tener sentido enfocarla como una optimización con dataforma. Pero eso es fase 2, eso es futurible, eso no es para ahora.

**Juan Carlos Basurto Davila**: Y me suena también infra. Me suena un poco también infra.

**Ana Belén de la Morena Álvarez**: Mhm.

**Juan Carlos Basurto Davila**: Yo solo voy a decir una cosilla y me tomo la palabra de Najo para eso.

**Miguel Traspuesto**: What?

**Juan Carlos Basurto Davila**: Ya que mencionas DBT, sí que me interesa en algún momento hablar bien de DBT porque yo estaba teniendo en la mente de DBT. De hecho, para que se ha metido en algún momento, no. Ahora tengo que honestamente aprender más sobre Dataform, pero en principio,

**Miguel Traspuesto**: Okay.

**Juan Carlos Basurto Davila**: ya que hablaste sobre. Sobre los pipelines, avanzar, sí que nos interesa llevar todo esto a composer, no al final del día como orquestador,

**Miguel Traspuesto**: Sí, sí, es así.

**Juan Carlos Basurto Davila**: ya un poquito antes de dbty para complementar la parte de calidad, en algún momento vamos a tener la discusión de cómo implementar. Los chequeos de calidad si van a ser DAGS o van a formar parte de los DAGS de los pipelines, vale, o si van a ser independientes y bueno, parametrizables y toda la cuestión. Vale, porque eso sí que nos interesa. Y luego para la parte de DBT no desechar DBT todavía, aunque sí que nos nos gustaría. ¿Entender por qué dataforma no debe de poder, vale? Te explico.

**Ana Belén de la Morena Álvarez**: Sí, de hecho, es son 2 líneas de trabajo en paralelo. Una es la migración de esto con cumplimiento del mayor posible, el mayor posible número de estándares y otra cosa es la definición de la de la futura plataforma de datos sobre Google. En esa definición habrá una definición

**Juan Carlos Basurto Davila**: No.

**Ana Belén de la Morena Álvarez**: funcional y habrá una definición técnica. Y en la definición técnica tendremos que conocer las distintos posibles componentes y hacer un una matriz de pros y contras, una matriz DAFO. Vale oportunidad, fortalezas, debilidades, oportunidades, riesgos. De cada una de las herramientas para que en el design authority que tenemos interno, dentro de lo que es el equipo de datos, podamos decidir cuál es la plataforma futura de la compañía de datos. Entonces ahí es importante evaluar DBT, pero evaluar DBT con otras opciones y ver.

**Juan Carlos Basurto Davila**: Y disculpa que.

**Ana Belén de la Morena Álvarez**: ¿Cuál internamente en Codere, cuál es la que mejor puede encajar?

**Juan Carlos Basurto Davila**: Justo, hemos ya tenido algunas conversaciones internas sobre justamente esto y hay varios parámetros que nos interesan revisar una de las razones por las que obviamente estamos. Entendido muy bien que esto va a ser a lo largo de código y yo siendo fanboy de código por sobre cualquier otra cosa, porque siento que tengo más control, pero al final del día la evaluación, como bien dice Ana Belén, a nivel de plataformas, lo que convenga en todo en función de varios aspectos. Vale, yo sé que código es un excelente para hacer mantenimiento cambio. incidencias evolutivos. Yo prefiero por eso, pero también hay otros factores que juegan en este en esta ecuación. Así que bueno, no digo más porque se están transcribiendo y está grabando y después voy a poner en la soga del cuello. Entonces ahí me queda. Vale ahora, si me permiten, quisiera ir a las partes de apuestas deportivas. Vamos, vamos un poco viendo y pensando entendiendo apuestas deportivas. Vale entonces. Hablemos un poco de esto, no esto se los habrá pasado ya a Pablo, lo habrá subido, pero un poquito para entender dónde nos vamos a mover, dónde que representa. Primero hablemos de la parte de lo que les ha pasado a él y los orígenes y lo que hay en el código. Vale, entonces todos estos son los orígenes. Que forman parte de apuestas deportivas, el primero es BT. No, que son siglas Best Gaming Technology. Básicamente es la empresa que tiene este, digamos, de la cual nosotros tenemos este servicio de obtener toda la información de data de retail y online para España. Vale, y esta parte tiene todo lo que es apuestas. Información de apuestas, los ingresos, las retiradas. Me falta aquí, los nodos y para entenderlo, del nodo nodo para BGT, para el lenguaje, digamos DBGT es cualquier cosa. Básicamente puede ser en retail una sala. Puede ser una terminal en online, puede ser un usuario. Vale, todo es nodo, toda entidad es un nodo, vale. como dije online solo España Ya lo vamos a graficar vale pero de momento estas son un poco definiciones aquí Pablo donde yo vaya hablando y me vaya equivocando Ana Belén también o nueva quieren expandir por favor agregar algo

**Pablo Martinez Aragón**: Sí. Te voy a , Te voy a corregir, no, BGT es todo el sistema de apuestas que

**Juan Carlos Basurto Davila**: Vale, gracias.

**Pablo Martinez Aragón**: tiene la compañía exceptuando la parte de online de México. Vale, o sea, aquí tenemos retail de online. En los países que tenemos actualmente licencias, tenemos en retail, sería España, sería México, Panamá, Colombia. Vale, eso en retail en sala, vale, y en el mundo online sería España.

**Juan Carlos Basurto Davila**: Mhm.

**Pablo Martinez Aragón**: Pero. ¿Sería Colombia, Panamá y Argentina, vale?

**Juan Carlos Basurto Davila**: Vale, aquí estoy.

**Pablo Martinez Aragón**: ¿Te puedo el resultado, vale?

**Juan Carlos Basurto Davila**: Sí, gracias. Vale, de ahí tenemos. Podre ID, qué es lo que maneja en información pensándola del grosso modo es sobre los usuarios como tal, pero también la parte de cuentas, bueno, cuentas, no usuarios, límites, sesiones de juegos, información de login, pero también información de depósitos, retiradas y apuestas que está en sincronía con. Con BGT. Sin embargo, BGT es el origen. Bueno, BGT, Playtech, los otros que vamos a ver, pero en esencia, BGT lo consideramos como el origen primario de información de apuestas, ¿vale? Está codera ID para online. Para todos los países menos para México y Argentina, para México y Argentina tenemos, bueno, primero Argentina, Coderedicaba. El mismo alcance y estructura de Core ID que ves aquí arriba, pero es para el país de Argentina y Playtech, pues también el mismo alcance de Core ID, pero solo para México. Entonces, con eso cubrimos, digamos, apuestas y la información de usuarios de cuentas, digamos, no. Y luego la parte de apuestas del online este en México está en Yembet. En otro origen, hay otra parte de customer service en retail que tiene información generada por la parte del área de customer service. Ahí no sé, Pablo, ¿quieres agregar alguna cuestión más?

**Pablo Martinez Aragón**: En la parte de gestión al cliente, vale, hay formas. El cliente básicamente puede ser reitero o mal, no tiene puede ser frente reitero. Es decir, atención al cliente se dedica a dar soporte a todo el de nuestros clientes, ¿vale? Entonces, y aquí en esta, en este bloque también está la gestión de todos los maestros datos a nivel eje retail, ¿vale? Y hay una relación entre las salas, los terminales, vale que están en la parte de apostas. Poco más que decir.

**Ana Belén de la Morena Álvarez**: Sí, importante en este caso, el cubo de apuestas deportivas no

**Juan Carlos Basurto Davila**: Luego, sí. And.

**Ana Belén de la Morena Álvarez**: solamente soporta información de apuestas deportivas. Vale, que es algo que ya creo que ha estado hablando Javier con Alejandro. Vale,

**Pablo Martinez Aragón**: Mhm.

**Ana Belén de la Morena Álvarez**: esto es algo que tenéis que analizar internamente dentro de De Botín. El cubo es un cubo que soporta varios módulos funcionales, no el de apuestas deportivas, que responde principalmente a la información que han comentado Juan Carlos y Pablo, incluida la parte de Wallet. Si no me confundo, Pablo. Y luego, adicionalmente a eso, está. La información de customer service, donde no solamente se traen los maestros de datos del eje retail, sino también información también de actividad que se realiza desde el centro de atención a usuario y adicionalmente información de Club Codere España, que es como la tarjeta de fidelización. ¿Que está en Sievel? La parte de customer service, salvo entiendo los maestros y la parte de club Codere, no está ahora mismo en Databricks porque Databricks se limitó a la migración solamente de la información que se necesitaba para traders, para apuestas deportivas, vale para los consumidores de. Los datos de apuestas deportivas. Otra cosa es que se evalúe si bien sea en esta fase o bien sea en una fase posterior, la información de customer service y de Club Codere se suba también a Google para que ya todo el alcance del cubo que se quiere decomisionar estuviese en Google. Y se definiese un plan de comisionamiento progresivo que eso lo definiríamos dentro de Codere. Vale, entonces ahí simplemente que sepáis que hay más información en ese cubo que lo que es el mundo de apuestas deportivas. No está en Databricks esa ese otro más a más y habrá que ver si en una fase posterior o en esta fase por parte de Botín. ¿Podríais asumir también ese esos desarrollos adicionales? Vale, como comento, ya Javier se lo anticipó a Alejandro y es algo que tendremos que iterar también en líneas de trabajo específicas. Vale, porque eso a día de hoy está en mundo integration services y analysis services, principalmente si no recuerdo mal. O en la parte de vegetabular persistido, vale la parte de la capa gol del lo que

**Juan Carlos Basurto Davila**: Correcto. Check.

**Ana Belén de la Morena Álvarez**: es la línea esta de trabajo.

**Juan Carlos Basurto Davila**: Muy bien, sí, de hecho, integration services justamente Sandra que están definiendo los pipelines y el cubo está en analytics analysis services,

**Ana Belén de la Morena Álvarez**: Mhm.

**Juan Carlos Basurto Davila**: vale.

**Ana Belén de la Morena Álvarez**: Pero bueno, insistimos, somos conscientes de que eso es un masa más respecto al alcance y ahí pues analizamos internamente, primero analicéis vosotros y luego después, si queréis,

**Juan Carlos Basurto Davila**: Mhm.

**Ana Belén de la Morena Álvarez**: nos compartís el posible plan. A definir para conseguir en última instancia que todo el cubo esté subido a Google para que podamos hacer un decomisionamiento del cubo. Si no, seguiremos teniendo 2 mundos y ya sabéis que como no se plantee un plan de decomisionamiento en el corto plazo, al final terminamos teniendo setas por todas partes. Vale, ya te dejo, Juan Carlos, que sigas.

**Juan Carlos Basurto Davila**: Gracias, Amable. Luego hay 22 orígenes adicionales, uno es Siebel. En muchos casos, como verás, tenemos nombres o bien de las empresas o con muchos casos el nombre de de en este caso, pues de otra más que es que maneja, que es realmente un origen, una base de datos. Son todos, de hecho, bases de datos, excepto Gembed, por cierto, que es un API. Bueno, un web service que maneja la parte de Club Coder España. Que Club Codere es un programa, digamos, de fidelización y que esto también se cruza con alguna información, como te imaginarás, para llegar finalmente al Q uno. Igual, que es un cosmos de B del cual ya tenemos o estamos finalizando los la pincelazos. Que son necesarios para poder acceder de forma analítica, digamos, y después consumir esa información, llevarla primero a una capa bronce, pero está ya básicamente toda la parte de saldos de clientes en crudo, es decir, de manera transaccional los saldos de los clientes como tal, que luego también se. Puede a manera de agregado resumen encoder ID obtener, pero aquí está el crudo de la transaccionalidad. Vale.

**Miguel Traspuesto**: ¿Una pregunta para Pablo, el Excel este que me pasaste,

**Juan Carlos Basurto Davila**: Bing.

**Miguel Traspuesto**: que creo que la respuesta va a ser que no cubre todos estos orígenes, no?

**Pablo Martinez Aragón**: No, el que te he pasado esto, Miguel, cubre DGT, Coder ID, bueno, Codercava, Playtech. Y customer services.

**Miguel Traspuesto**: Vale, se en vez que es la API está pública.

**Pablo Martinez Aragón**: Los 2 últimos. Bueno, API es que la es que la API sí, a ver lo que aquí Miguel, creo que te paséis y más recuerdo es a ver para no recoger datos históricos y que invoque datos hacia por arriba. Vale, vos puedes invocar la API y descargar ficheros, vale, salía un montón de información a descargar. Vale, nosotros ya tenemos guardado esto en un

**Miguel Traspuesto**: Hello.

**Pablo Martinez Aragón**: modelo de SQL, vale, con lo cual te pasa lo que es el que más recuerdo. Las tablas de la función que tenemos en esa base de datos que recogemos tanto del eje de GemBet como el eje del de Playtech, que es un MySQL María de B. Vale, en el PlayteMASQL lo veremos aquí es que el origen de datos solamente de la ventana de datos de 3 días y empieza a borrar, con lo cual, bueno, aquí. El workaround que hemos hecho es exactamente, pues coger nuestra información que tenemos en SQL y volcará directamente a las etapas correspondientes de de la poitatories. Vale, aquí sería algo partido. Vale, no tendría sentido pedirle aprobador recargar la información histórica, más que nada porque el servicio que tenemos de MySQL es muy, o sea, es no es un recurso que esté muy optimizado. Vale, hacer consultas se tira mucho tiempo en resolver la descarga de datos y es algo que el problema es muy malo, con lo cual aquí es las soluciones de la información que tengo en SSQL, las tablas. Vale, te lo saca un poco alto, o sea, te saca todo el listado, vale, pero sí que es verdad que tengáis toda la información posible que me pediste.

**Miguel Traspuesto**: Mhm.

**Pablo Martinez Aragón**: Sobre todo eje de datos y que sea transparente, vale.

**Miguel Traspuesto**: Vale, bien. Y de Sievel iguales, nada, no esas van a van aparte porque.

**Pablo Martinez Aragón**: De la parte de siebre, que es lo que es, que es lo que comentaba Ana, es un eje. A ver, aquí voy a avanzar un poco más el tema, vale. En la parte de los procesos Databris no se incorporó porque es un proceso que nos

**Miguel Traspuesto**: Good.

**Pablo Martinez Aragón**: viene heredado hace mucho tiempo. No conocemos interfaces, se construye un data bark y el eje de inicialmente que. Que yo gestionaba, vale, aparte apuestas, lo que se se nos demandó es obtenismo acción de Satamar para subirlo a la parte de la Tablehouse, vale, con lo cual aquí la idea y antes un poco las cosas es ver cómo están esos procesos a nivel capa bronce. Silver. Que es que el destino sería un gap a gold ir a hacerlo, vale, para hacerlo en término. Esta parte no está bien. El flujo no está bien construido, o sea, tenemos que hacer un huecarrón para tener datos cruzados de la parte de España a nivel de apuestas y la idea de hacerlo es lo más limpio posible, vale a nivel ecosistema capas, vale. Y luego del Wallet, aquí lo que comentaba antes esto Juan, a ver, esos Wallet básicamente nosotros para que haga información de la parte online de saldos invocamos una función que nos definió el equipo de producto en un sign up serverless. Vale, nosotros ejecutamos una consulta de SQL. Y de cada innovación, vale, se ha disponizado hace poco el wallet a nivel mirroring de fabric, vale de todo el ecosistema que tenemos de wallet, que está en Cosmos DB, colocar aquí en la parte del wallet. Bueno, pues solamente cubrimos lo que teníamos actualmente en el ecosistema de BI en y veremos. ¿Qué tendríamos que hacer o qué tenemos que hacer si hacemos un cambio a nivel de estrategia de la parte del wallet que está en Cosmos DB? Vale, con la parte del mirror y de la vale.

**Ana Belén de la Morena Álvarez**: Yo, si os parece, de cara a las reuniones de seguimiento, pondría estos como posibles fuera de alcance a analizar, vale, o posibles riesgos para lo que es la migración efectiva de lo que es el mundo de apuestas deportivas. Para hacer un zoom específico en base al análisis que realicéis y también en base a la evolución que se decida dentro de Codere, vale, pero yo creo que sí es importante hacer monográfico en estas 2 líneas adicionales de trabajo y ver en qué medida le podemos la las podemos ir avanzando. No sé, Urbano, si te parece.

**Juan Carlos Basurto Davila**: Perfect.

**Urbano Llamas**: Sí, efectivamente se ha con el equipo. Alguna vez hemos comentado que efectivamente se adivinan ya temas que estrictamente están fuera del alcance, , pero que hay que ver un poco qué riesgos hay, hasta qué punto, en un momento determinado decir oye, esto hay que hay que meterlo dentro del proyecto. Y a lo mejor podría ser una PCR, una ampliación, etcétera. ¿O qué partes decimos? Esto está, lo ponemos en lo que es el documento del

**Ana Belén de la Morena Álvarez**: Por.

**Urbano Llamas**: Discovery, se planifica cuál puede ser una arquitectura futura y pasa a ser fase 2. Espero que de alguna manera ya quede bien.

**Ana Belén de la Morena Álvarez**: Mhm. Mhm.

**Urbano Llamas**: Bien analizado y que vosotros podáis internamente también discutir, pues lo que comentabais antes, no todo lo que es la arquitectura objetivo, no solo para el proyecto, sino de manera global, para todo lo que es el data de manera global.

**Ana Belén de la Morena Álvarez**: Sí, es muy importante transparencia total de

**Urbano Llamas**: Pero.

**Ana Belén de la Morena Álvarez**: la realidad de las cosas y visión global de cara a que no. El objetivo no es entregar y que luego después esto no lo consuma nadie o no sea

**Urbano Llamas**: Yes.

**Ana Belén de la Morena Álvarez**: posible consumirlo porque no se puede comisionar lo otro. El objetivo es el éxito de la iniciativa y ahí tenemos que ver un poquito qué palancas movemos.

**Juan Carlos Basurto Davila**: Mhm.

**Ana Belén de la Morena Álvarez**: Perfecto, gracias.

**Juan Carlos Basurto Davila**: La tiene. Bien, luego de ver esto y justo antes de poner todo esto en el mapa, un poquito viendo el proceso en esencia, tenemos todos los orígenes por un lado, luego pasamos a un servidor que tiene todas estas siglas, que no me acuerdo qué es la Z, pero esto es. España Pablo bueno apuestas deportivas lo ven aquí ADD y staging no porque esta parte es una primera transformación de las capas Silver y luego Silver staging que es como lo lo hemos llamado el motivo es porque en muchos de los casos encontramos Si no son inconsistencias, son actualizaciones de los datos porque hay datos que son transaccionales y que van cambiando en el tiempo y hay otros que son un poco más CCD, ¿no? Y que al final del día se van transformando o se van modificando en la misma, mejor dicho, la ausencia de CCD porque se van modificando. El registro o por cualquier otro tipo de incidencias requiere realmente de esta regeneración y no necesitamos hacer una recarga completa, por así decirlo. Por eso ups, lo llamamos Silver Stayin al final día es una capa adicional. En este servidor viven.

**Ana Belén de la Morena Álvarez**: Stop!

**Juan Carlos Basurto Davila**: Todas los paquetes cis. Vale, ahí que transforma los datos de orígenes y hacia el aquí no sé por qué puse DWG. Es doble H. Vale, no, entonces. Básicamente este es el servidor donde viven esos paquetes. Y donde transformamos los datos de esta manera, vale, y luego pasamos al Data Warehouse, que lo verá en muchos sitios. Be tabular, no de que es donde tenemos las capas gold y donde también tenemos algunos procedimientos almacenados que transforman datos y generan algunas otras tablas. Para finalmente llevar todo el cubo, no de aquí de del cubo consume el de la capa gol del Data Warehouse. Y aquí, como mencionaba muy bien Ana Belén, está, vamos, toda la parte de producto, retail online, customer service, liquidación financiera, que no solamente es lo que estamos viendo en el Data Brix. Digamos de la parte del código de Databix, si no hay otras. Otras, digamos, otras verticales, doctor, ¿cómo le llamamos? Otras verticales de negocio que están también consumen de aquí, vale. Me meto un poco a hablar de la idea del de comisionamiento, que evidentemente lo vamos a tener que ir haciendo de forma progresiva. Ana Belén, esto ya como que no sé si lo quieres complementar, pero en principio teniendo esas primeras 2 partes importantes que una es la parte de código data brix que cubre. La mayoría de los orígenes y transformaciones al mismo tiempo, pues sí que nos interesaría en ir en la planificación del decondicionamiento, digamos. Ir retirando. Ciertas de estas partes del cubo y luego cambiar el no hacer un switch hacia, en este caso sería entiendo B query, no que es quien es donde tendríamos toda esta información. Sí, Miguel.

**Miguel Traspuesto**: ¿Y antes de Antes de ir a eso, una pregunta, CCS y liquidación, qué son dentro de vuestros, no sé, áreas, productos de datos o tal, sí.

**Juan Carlos Basurto Davila**: CCSCCS es customer service.

**Miguel Traspuesto**: Customer Service, vale, y liquidación que entraría.

**Juan Carlos Basurto Davila**: Mhm. Aquí hay una parte también que cruzamos la parte de los datos de toda la transaccional de los ingresos y las retiradas y toda la parte de no financiera con otra parte que está. Me acuerdo aquí, Pablo, ¿cuál es la parte que donde cruzamos esto?

**Ana Belén de la Morena Álvarez**: Sincronizar a Oliver Sales sin que te lo fue.

**Juan Carlos Basurto Davila**: Pablo, está ahí.

**Ana Belén de la Morena Álvarez**: María la hace la.

**Pablo Martinez Aragón**: Perdón, que se me ha ido cacos, estoy, estoy, hago decía la liquidación de esto,

**Juan Carlos Basurto Davila**: No te preocupes.

**Pablo Martinez Aragón**: Miguel, repite por.

**Miguel Traspuesto**: ¿Sí, no, qué es, qué tiene? ¿Qué objetivo tiene?

**Ana Belén de la Morena Álvarez**: I'm in my ****.

**Pablo Martinez Aragón**: El objetivo básicamente es a poder hacer una liquidación del flujo de ingresos de

**Ana Belén de la Morena Álvarez**: Yeah.

**Pablo Martinez Aragón**: España.

**Ana Belén de la Morena Álvarez**: That healthy.

**Pablo Martinez Aragón**: Eat online.

**Miguel Traspuesto**: Vale.

**Ana Belén de la Morena Álvarez**: Es uno de los consumos de la información de apuestas.

**Miguel Traspuesto**: Man.

**Pablo Martinez Aragón**: Básicamente ahí son como de hay aplicativos que se descargan de la información de la parte analítica vale o de lata warehouse. Ahí es creo que dependiendo de la estación tenemos diferentes sabores, pero lo que hacen es consumir información de la parte analítica o de lata warehouse para generar un flujo de lización automática. And SAP. No.

**Ana Belén de la Morena Álvarez**: Pero que es información, pero que consume información de es uno de

**Miguel Traspuesto**: Vale.

**Ana Belén de la Morena Álvarez**: los consumos de específicos de apuestas deportivas, no Pablo.

**Pablo Martinez Aragón**: Sí, correcto, tanto la vieja de retail como.

**Juan Carlos Basurto Davila**: Mm.

**Ana Belén de la Morena Álvarez**: O sea, eso sí estaría dentro del scope de consumo. Vale, aquí un par de temas, el cubo, por poner un poquito más en contexto que nos estuvo comentando la semana pasada, Pablo, a nosotros, no a vosotros, internamente a nosotros, por eso. Os comento, pero quien tiene toda la foto es Pablo. La filosofía que había por parte de la anterior dirección de data era un único cubo que soportase toda la información que se pudiese necesitar por parte de todas las áreas de negocio y de todos los dominios funcionales, motivo por el cual este cubo no solamente soporta información de apuestas deportivas, sino también soporta información. Del club Codere y soporta información de customer service. Eso es algo que, bueno, con el paso del tiempo entiendo que ha ido cambiando en Codere y que tenemos que replantear en la nueva plataforma de datos si va a haber servicios de datos específicos como business data, entornos más allá de lo que es el la capa gol, que es global. Sino luego después, como lo que podrían ser datamars específicos para cada uno de los sabores de análisis que tiene que hacer por parte de negocio, en cuyo caso habría un cubo o similar específico por cada uno de los consumos, o el planteamiento es una única capa de consumo. Que sea disponibilizada a todos los usuarios. Eso es algo que tendremos que ver en la nueva plataforma de datos. ¿Cómo lo definimos? En este caso, el cubo de apuestas deportivas se circunscribía a la filosofía de un único cubo con todos los módulos y todos los dominios funcionales, motivo por el cual aquí hay información en este cubo más allá de apuestas deportivas. Vale, luego esto hace que tengamos que tener en cuenta muy bien la estrategia de decomisionamiento, como comentaba Juan Carlos, en el sentido de que como este cubo da servicio más allá de lo que es el dominio de apuestas deportivas, tenemos que mirar ahí principalmente Codere, pero. Os solicitaremos acompañamiento o ayuda en la definición de esa estrategia de decomisionamiento progresiva para garantizar que en el medio plazo, por no decir corto plazo, en el medio plazo consigamos decomisionar toda la plataforma actual. Que pasaría a ser sustituida por Google. Y ahí estamos hablando no solamente de Databricks, sino también de este entorno que os está mostrando o que os ha estado mostrando Juan Carlos sobre análisis services e integration services, que el objetivo final es decomisionar el mundo de apuestas deportivas. Allá donde esté, y ahora mismo tenemos 2 mundos de apuestas deportivas, Data Bris, que todavía no está en producción, pero que era el candidato a decomisionar esto y este que os está mostrando Juan Carlos, si al final tenemos apuestas deportivas en Google y no conseguimos decomisionar. Lo que tenemos a día de hoy, pues haremos hecho un flaco favor en el proyecto a Codere y esa estrategia de decomisionamiento es vital. Ahí estuvimos hablando internamente con Javier, el definir las palancas que permitan demostrar a negocio los beneficios de este decomisionamiento. para que. Se una negocia este decomisionamiento, porque si no, por más que implementemos esto en Google, no lo va a consumir negocio. Y tampoco es plan de que lo impongamos dentro de IT, porque entonces el riesgo de que se nos echen encima en cualquier comité de dirección alto. Entonces tenemos que conseguir definir cuál es y levantar qué beneficios estamos consiguiendo con esta nueva plataforma. Para que ellos se suman al carro y sean los primeros interesados en empezar a consumir la nueva plataforma y les empecemos a desconectar de la antigua. Vale, y luego el último punto está aquí. Juan Carlos ha mostrado el entorno que hay sobre análisis services, integration services, es decir, sobre mundo Microsoft. Luego está el mapa general sobre mundo Databricks, vale, donde principalmente se está consumiendo Park Spark con este framework y muy importante, se tiene el enfoque medalio, vale capa bronce, silver y gold con una. Especificidad, aquí tenemos cuatro capas: está la bronce, la Silver, la Silver Staging y la Gold. La Gold es la Gold que vosotros conocéis. La Silver Staging es lo que vosotros entendéis más por la Silver. Vale, luego está la bronce y la Silver y os comentamos un poco cuál es la. La diferenciación realmente en Databricks se estaba considerando como bronce el mantener un histórico de toda la información que podía residir en origen. ¿Por qué? Porque, como bien ha comentado Pablo, hay algunos orígenes de datos que no guardan el histórico. Ni siquiera almacenan en frío en discos de seguridad ni nada, o si lo guardan, es muy difícil acceder a ellos, en cuyo caso, el planteamiento de arquitectura que definió Pablo para intentar cubrir esta limitación es utilizar la capa bronce para depositar. Toda la información que históricamente se ha obtenido del origen y que si en un momento dado hay que hacer un reprocesamiento, tengamos disponibilidad de esa información y luego después la capa Silver sería la foto de lo que tiene origen con todo el histórico, es decir, el a Bm. Que tiene origen de los datos alta, modificación y baja, es decir, la gestión a BM de todos los datos y de toda la actividad, tal y como lo vería negocio si accediese al transaccional, pero en un enfoque preparado para que luego se pueda consumir en la carga del resto de capas. ¿Vale entonces? Si en Si accedes a la capa Silver de apuestas deportivas, si quieres ver las apuestas de hace una semana o los movimientos que tuvo una persona hace una semana y accedes al origen de datos y accedes a Silver, la foto es la misma con el handicap de que si quieres saber la información. Del origen este que se borra los 3 días, que no me acuerdo cómo se llama. Quieres saber la foto que tenía hace una semana en la capa Sin Ver lo tienes, pero si fueses al origen no lo tendrías. Entonces con eso se limita la de la debilidad, por decirlo de alguna forma, que tienen el las capacidades de almacenamiento de los orígenes. Pero además, respetamos la capa medallion. Lo único que necesitamos una capa más para poder soportar el enfoque medallion. Entonces, realmente las Silver a lo mejor no se debería llamar Silver, pero tampoco sabíamos muy bien, o sea, en su momento tampoco se sabía muy bien cómo llamar. Y la Silver Steeling es lo que vosotros entendéis como Silver. Vale, y luego la gol, la gol. Pablo, espero haberme explicado bien, me corriges sinoa.

**Pablo Martinez Aragón**: Sí, no te puedo corregir estaban muy bien. Además, justamente les ocurre eso por un tema de nuestros orígenes, que hay otros que están historificados, estos que no nos borran, vale, y ocurre en bastantes fuentes. Desdoblamos un poco esa filosofía de Melanio en una capa. Bueno, distorsiona un poco el concepto bronce, vale, y Silver. Y lo que vamos a adaptar un poco a nuestro a nuestro mundo Codere, vale, pero bueno, yo creo que ha quedado bastante bien explicado y entendéis un poco la filosofía de nuestra capas.

**Ana Belén de la Morena Álvarez**: Lo cual, sinceramente, me pareció un planteamiento muy acertado porque y tendríamos que ver en qué medida proyectamos ese planteamiento. Las capas se pueden llamar como vosotros consideréis, pero sí es importante no perder ese más a más que se consiguió en el en lo que es la arquitectura de Databricks. No perderlo en Google. Ahora tendríamos que ver con vosotros cómo llamar a las capas y cuál es el componente tecnológico que debería persistir cada una de esas capas. Y vuelvo a pasar la palabra a Juan Carlos, perdona a Juan Carlos,

**Juan Carlos Basurto Davila**: No, excelente. Entre más, entre menos hablo yo,

**Ana Belén de la Morena Álvarez**: que te he roto un poco el.

**Juan Carlos Basurto Davila**: menos parece que estoy monopolizando el testigo. Muchas gracias Antonio Belén, porque todo esto va complementado a lo que ya hemos conversado anteriormente. Para esta diapositiva lo único que me queda a mí mencionar adelantándome yo de que tú hacerlo no la de Nostradamus es esto. Obviamente esto no cambia los orígenes, evidentemente son los orígenes. Todo esto ya sabemos que están en o en SQL Servers que luego por dentro tienen paquetes SYS que se ejecutan y que ahora en esto evidentemente el reemplazo es Databrix, pero yo entendería que para este caso estaríamos viendo un Dataproc. Más no un dataproc, más o un composer, no. Y en ese sentido no de orquestador. Esto es lo que a mí me se me viene con lo con lo que se de BCP.

**Miguel Traspuesto**: P. Y una persistencia en Bizquery y probablemente en storage algo, ya lo ya cuando lo diseñemos tal, pero sí.

**Juan Carlos Basurto Davila**: Sí. Eso antes de Antes de pasar, la razón por la que me gusta mucho composer es porque puedo mezclar código de Python que reside dentro del todo el bueno, la arquitectura de software. Sin pensar en el DAC, pero también que hay los operators, ahí sí que no sé cuál sería el creo que sí. Hay uno para Dataproc, que es el batch operator. Bueno, no sé, ahí ustedes sabrán un poco más de cómo lanzar esto desde Composer, pero es que hay casos donde probablemente a futuro no necesitemos Paice Park. Porque en un poco es necesario. Entonces, por eso me gusta mucho Airflow. Vamos a hablar del Airflow del composer, pero me gusta mucho Airflow porque podemos continuar con la lógica programática dentro de Python o de otros, no, porque también yo puedo, por ejemplo, tener un dataflow Ana Belén, donde no, donde no tenemos que hacer código, sino pintar cajitas. Y yo sí que lo puedo manejar desde el composer. desde. ¿Desde Airflow, verdad? Con operadores que lanzan ese y luego lo que me interesaría también en el cubo, el reemplazo, yo tendría entendería que es BigQuery, ¿no? Esa es la idea de, como bien dice Ana Belén, ya no tener todo necesariamente empaquetado en una sola cosa, sino ya data sets distintos que puedan servir a diferentes equipos. Good up.

**Miguel Traspuesto**: Sí, esa es la idea. Lo único que te digo es eso, la parte de persistencia lo miraremos internamente cuando tengamos ya la foto completa y pensemos un poco el diseño. Pero en la parte de persistencia,

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: igual tiene sentido meter para liberar carga en BigQuery la capa bronce, cosas que no se vayan a usar asiduamente como es. Esta fuente que se borra cada x días, pues lo que es el bruto, digamos de hace.

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: 2 meses, pues igual no tiene sentido que esté en

**Juan Carlos Basurto Davila**: Yeah.

**Miguel Traspuesto**: Bisquery, igual tiene más sentido que esté en Stores, que está ahí por si hace falta algún día.

**Juan Carlos Basurto Davila**: ¿Y esa storage cuál es? Esa es la otra, perdón por interrumpirte, pero sé cuál sería la storage.

**Miguel Traspuesto**: No, Storage, o sea, se llama, se llama Cloud Storage. Vale,

**Juan Carlos Basurto Davila**: Okey, vale, lo siento, es que dice que estoy.

**Miguel Traspuesto**: se llama así, es el S 3 WS en Azure, no sé cómo se llama,

**Juan Carlos Basurto Davila**: vale, sí.

**Miguel Traspuesto**: es almacén de objetos planos. Vale, eso lo tienes ahí como backup, es baratito, lo dejas ahí y apostar. Si algún día hace falta, lo puedes. reinjestar en BisQuery. Pero bueno, esto me estoy adelantando cuando toque ya

**Juan Carlos Basurto Davila**: Sale.

**Miguel Traspuesto**: lo cerraremos. Sí que es cierto que la capa final va a

**Juan Carlos Basurto Davila**: Vale, muy bien.

**Miguel Traspuesto**: ser BisQuery. Probablemente vayan a ser varios datasets de BisQuery. No sé hasta qué punto puede llegar a tener sentido. Creo que no. Pero Llegar a tener sentido varios proyectos que consuman de uno solo,

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: tener una separación por proyectos según caso de uso o cosas así. Eso ya lo iremos, lo iremos comentando y diseñando y ya os los pondremos cuando toque,

**Juan Carlos Basurto Davila**: Vale.

**Miguel Traspuesto**: y pero por lo demás sí, composer, bueno.

**Juan Carlos Basurto Davila**: Okay.

**Miguel Traspuesto**: Compulsion no manage service for Airflow. Ahora será el creo que está todo, que además tiene esa ventaja de que no te vendes, digamos, a usar Dataproc, te abres a cualquier otra, a cualquier otro proceso. Por ejemplo, ese servicio que es una API, pues igual sale más barato. Consumirlo a través de una de un cloud run, por ejemplo, que es pues es una imagen de Docker, metes código Python a pelo, no hace falta que sea PySpark, haces la petición,

**Juan Carlos Basurto Davila**: Yes.

**Miguel Traspuesto**: chupas datos y enchufas en Vico Eric. No PySpark no hace falta para nada y probablemente sea hasta más barato que Datapro.

**Juan Carlos Basurto Davila**: Eso es importante ahí.

**Miguel Traspuesto**: Y Flow tiene un conector para decir un lanza y pilla cosas, eso sí.

**Ana Belén de la Morena Álvarez**: Take good.

**Juan Carlos Basurto Davila**: Eso es importante aquí para Ana Belén, también es la ingeniería también del proceso de ingesta que hablábamos el otro día también.

**Ana Belén de la Morena Álvarez**: Sí, es muy importante de cara a la nueva plataforma de datos, saber qué piezas se van a usar, qué piezas tecnológicas, vale, y para qué, en qué casos, vale, y en la medida de lo posible, estandarizar su consumo. ¿Por qué?

**Miguel Traspuesto**: Mhm.

**Ana Belén de la Morena Álvarez**: Porque si al final la curva de aprendizaje, bien sea para evolutivos o bien sea para el equipo de mantenimiento, es muy elevada. O el coste de consumo es muy elevado o la los tiempos de resolver cualquier tema son muy altos. Se nos cae la foto. Entonces tenemos que encontrar el

**Juan Carlos Basurto Davila**: Mhm.

**Miguel Traspuesto**: sí, claro.

**Ana Belén de la Morena Álvarez**: equilibrio. O sea, no es plan tampoco de tener un SIMO de herramientas ni de. Probarlo todo, el objetivo es probar lo que nos sirve y tener claro en qué casos usamos cada uno de ellos, vale.

**Miguel Traspuesto**: Sí, yo aquí te digo, dependerá, por supuesto, de los volúmenes que estemos hablando, volúmenes de cambios, etcétera, y la posibilidad que deis vosotros de introducir nuevas piezas en el mapa. Pero yo, por ejemplo, en mi humilde opinión, es por regla general. APIs, ya sean públicas o privadas, es decir, servicios REST, lo que sea. Yo siempre tiendo a consumirlos con Cloud Run y lo único que hace es petición.

**Ana Belén de la Morena Álvarez**: Mhm.

**Miguel Traspuesto**: Cojo datos y lo mando a Bisquery, no hace nada más que eso. Después va a ser de datos transaccionales como puede ser MySQL, el Oracle, etcétera,

**Ana Belén de la Morena Álvarez**: Mhm.

**Miguel Traspuesto**: etcétera. Yo soy más pro de usar DataStream. En ciertos casos, DataStream se va un poco de precio, , pero soy pro de usar DataStream, que al final lo es una herramienta de CDC. Pillas el dog de cambios,

**Juan Carlos Basurto Davila**: Mhm.

**Ana Belén de la Morena Álvarez**: Uh-huh.

**Miguel Traspuesto**: lo enchufas a Vquery o a Storage y ya tú ahí. ¿Gestionar lo que tengas que gestionar, pero al final es eso, vamos cuadrando,

**Ana Belén de la Morena Álvarez**: Mhm.

**Miguel Traspuesto**: vale?

**Juan Carlos Basurto Davila**: Vale, lo vamos viendo, lo vamos viendo. Yo solo porque estamos cerca de igual voy

**Ana Belén de la Morena Álvarez**: Sí.

**Juan Carlos Basurto Davila**: a subir la presentación, vale, pero esto es un poco pintando lo que acabo de para ir viéndolo todos los la parte de los orígenes.

**Miguel Traspuesto**: Yeah.

**Juan Carlos Basurto Davila**: La Lo que conté sobre este servidor, no donde está las capas. Bueno, bronce, Silver, Silver, Silver, Silver, Silver Staging. El data warehouse y esta otra parte que comentó Pablo, que salta desde BGT a sievel, que lo habíamos visto de club code y luego esta parte donde hay menos visibilidad de este paquete SIS que que transforma esta parte de un data Mart en una base de datos del promo y cliente que finalmente llega a la warehouse. Vale. Y luego todo llega al cubo al final del día, no poquito pintando todo esto.

**Miguel Traspuesto**: Mhm.

**Juan Carlos Basurto Davila**: Va justitos, quiero dar una buena noticia. Ya están agregados todos ustedes a la al grupo Dentra ID, así que en principio ya tienen acceso a

**Ana Belén de la Morena Álvarez**: Thank you.

**Juan Carlos Basurto Davila**: Databyx de Box. No estoy muy seguro. Pablo, ahí tendríamos que ver tema de licencias.

**Pablo Martinez Aragón**: Mhm, correcto.

**Juan Carlos Basurto Davila**: Para que puedan solamente para que puedan ver el los repos, no aquí. Perdón, una cosa súper rápida que quede grabada. Acá verán en el tema de los repos porque

**Ana Belén de la Morena Álvarez**: Oh.

**Juan Carlos Basurto Davila**: sí que me quiero adelantar para. Para un poco contarles en el tema de los repos, este está en colega a pues el data core. Aquí tiene muchos, muchos repositorios,

**Ana Belén de la Morena Álvarez**: ¿Qué hacen así?

**Juan Carlos Basurto Davila**: pero aquí se darán cuenta, por ejemplo, Red BGT, Red Dynamics Online, Playtech, que pueden ver que son los. Estamos separados de la arquitectura de software que hemos hemos implementado ha sido por origen. Vale, ya BGT, todo esto y las la parte de los work core punto workflows maneja básicamente los workflows, los pipelines en términos generales que. Ya sabemos que no va a ser precisamente el o precisamente eso es lo que se va a ir a composer, que ya no se llama composer,

**Miguel Traspuesto**: Okay.

**Juan Carlos Basurto Davila**: para ver que lo voy a marcar. Vale, y pues el aquí puede ver a Siebel también, ¿no? Bueno, en fin, yo creo que sería bueno mapear esto. Lo voy a solicitar también una y lo voy a incluir en la en las diapositivas para que sepan cuáles son los relevantes, porque aquí hay otros otros proyectos, ¿no? Entonces lo relevante para apuestas deportivas. o K.

**Miguel Traspuesto**: Vale, perfecto.

**Ana Belén de la Morena Álvarez**: Vale.

**Juan Carlos Basurto Davila**: Y también data brix, te voy a pasar cuál es el workspace, que también deberían tener acceso para un poco ver cómo los pipelines.

**Miguel Traspuesto**: Perfecto, perfecto.

**Juan Carlos Basurto Davila**: Anabel y me vas a decir algo, te interrumpí.

**Ana Belén de la Morena Álvarez**: No, simplemente cuando ya se hubiese

**Juan Carlos Basurto Davila**: vale.

**Ana Belén de la Morena Álvarez**: terminado, próximos pasos concretar ya los siguientes pasos de esta semana.

**Juan Carlos Basurto Davila**: Hmm. Bien, está bien. Sí, con estos accesos que ya tienen revisan esta información y continuamos con otra sesión el día miércoles. ¿Cómo fue la semana pasada? También para un poco revisar el continuar con la revisión de apuestas, pero ya a nivel qué es una apuesta, ¿no? Y empezar a pintar justamente esas partes también.

**Miguel Traspuesto**: No, perfecto, perfecto.

**Juan Carlos Basurto Davila**: Take it.

**Urbano Llamas**: ¿Está agendada ya, está Juan Carlos? No.

**Juan Carlos Basurto Davila**: No lo voy a agendar ahora justamente. Otra cosa,

**Ana Belén de la Morena Álvarez**: Te lo quiero.

**Juan Carlos Basurto Davila**: les voy a enviar si no les molesta no solo asus correos desde Botín, sino también a correo respectivo de Codere para que también tengan acceso

**Ana Belén de la Morena Álvarez**: Yes.

**Juan Carlos Basurto Davila**: inmediato a la grabación. Porque tú creo que ya lo tienes Miguel,

**Ana Belén de la Morena Álvarez**: Cortana.

**Miguel Traspuesto**: No.

**Juan Carlos Basurto Davila**: tú ya lo tienes de todos modos, pero.

**Miguel Traspuesto**: Luego, cuando se acabe esta, te confirmo si tengo o no tengo,

**Ana Belén de la Morena Álvarez**: Doctor. That's fun.

**Miguel Traspuesto**: diría que sí, pero si tengo esto o no, ya te te digo.

**Juan Carlos Basurto Davila**: Vale. Vale. Ana Belén, yo sé que tienes algo más que decirte.

**Ana Belén de la Morena Álvarez**: Sí, bueno, intento cerrar las reuniones para levantar los casos de uso de IA y la reunión para que os compartan el alcance y la filosofía del framework. Respecto a un framework, un tema relevante. El framework, aunque está desarrollado, obviamente está sujeto a evolución. Que cuando os presentemos el framework veis alguna capacidad, alguna funcionalidad que consideráis interesante que esté. Todavía tenemos tenemos disponibilidad y capacidad para que el equipo que ahora mismo lo ha desarrollado lo pueda evolucionar. Entonces, si veis cualquier tema aconsejable que

**Miguel Traspuesto**: Mhm.

**Ana Belén de la Morena Álvarez**: esté en el mundo Databrix, porque consideréis que se puede aprovechar en todo en parte cuando se suba a Google, con independencia del ajuste de código, sentiros con total libertad para proponerlo y para solicitarlo, porque ahora mismo tenemos una serie de sprint de trabajo que sí tenemos el equipo. Con actividades a realizar, pero a lo mejor a partir del de mediados

**Juan Carlos Basurto Davila**: Perfect.

**Ana Belén de la Morena Álvarez**: de octubre se podrían dedicar a cualquier evolución que veamos que puede ser interesante. Y de aquí a fin de año tenemos esa capacidad, o sea, que fenomenal, estaríamos alineados.

**Juan Carlos Basurto Davila**: No tengo que tengo que correr otra reunión, me disculpan, pero envío entonces está y si quieren, ahí vemos tanto la parte de apuestas como la parte también de del framework, vale o k.

**Miguel Traspuesto**: Sí, y una porfa para hacer un tour de azure.

**Urbano Llamas**: Bueno.

**Miguel Traspuesto**: Para que nos expliques un poco DataBris, dónde está, cómo está,

**Juan Carlos Basurto Davila**: Vale. Sin problema.

**Miguel Traspuesto**: dónde están los datos, los jobs, etcétera. Vale como lo tenéis.

**Juan Carlos Basurto Davila**: Listen.

**Ana Belén de la Morena Álvarez**: Esa para es a lo mejor mañana, porque no sé si lo necesitaréis con

**Juan Carlos Basurto Davila**: Mañana, mañana, mañana.

**Ana Belén de la Morena Álvarez**: cierta urgencia.

**Miguel Traspuesto**: A ver, cuanto antes mejor y lo excepto.

**Juan Carlos Basurto Davila**: Vale.

**Ana Belén de la Morena Álvarez**: Pues si puedes buscar, si tienes tu disponibilidad, Juan Carlos, Juan Carlos y Pablo, porque creo que sois los que más podéis

**Juan Carlos Basurto Davila**: Sí, yo hago, me hago, me hago tiempo, no se preocupen, yo lo veo, vale. Bueno,

**Ana Belén de la Morena Álvarez**: enseñar.

**Juan Carlos Basurto Davila**: discúlpenme, estoy en 5 minutos ya tarde, vale, nos vemos, vamos luego. Sí,

**Ana Belén de la Morena Álvarez**: Yo iré de aliente. Yo iré de oyente, vale, hasta luego, gracias, chao.

**Urbano Llamas**: Gracias. Venga.

**Pablo Martinez Aragón**: Not all the time.

**Juan Carlos Basurto Davila**: invitadísima. Bye. Chao.

**Urbano Llamas**: Tom.

**Anderson Ramírez Celis**: Hello, muchas gracias.

