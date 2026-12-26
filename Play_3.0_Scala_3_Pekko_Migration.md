# Play 3.0 + Scala 3 + Apache Pekko migration

## Version selection

Play 3.0.12 is the patch documented by the official migration guide consulted. Scala 3.3.7 is an example LTS-line pin, not a claim that it is the latest Scala release. Play officially supports Scala LTS lines; newer non-LTS compilers may work but are not officially supported. Verify current releases at [Scala downloads](https://www.scala-lang.org/download/) and [Play releases](https://github.com/playframework/playframework/releases). JDK 21 is a conservative LTS choice. Keep sbt 1.10.7 initially to isolate changes.

## Required changes

| Play 2.9 | Play 3.0 |
|---|---|
| com.typesafe.play | org.playframework |
| akka.actor | org.apache.pekko.actor |
| akka.pattern | org.apache.pekko.pattern |
| akka.util.Timeout | org.apache.pekko.util.Timeout |
| AkkaGuiceSupport | PekkoGuiceSupport |
| akka.* config | pekko.* config |
| play.akka.* | play.pekko.* |
| Scala 2.13 | Scala 3 LTS |

Routes, Play JSON, Action.async, Guice annotations (javax.inject), Props, supervision directives and Ask semantics stay the same. Play provides Pekko transitively; do not independently pin its actor library unless necessary. Classic actors remain supported; Typed is optional, not a migration requirement.

Scala 3 accepts much of the Scala 2 syntax in this example. You may optionally use `import org.apache.pekko.actor.*`, `given Timeout = Timeout(3.seconds)` and `(using ec: ExecutionContext)`. No syntax rewrite is required for this example. Audit macros, implicit resolution, cross-built dependencies and compiler plugins in larger projects. Do not mix Akka ActorRef with Pekko ActorRef. Streams, Materializer, ByteString and TestKit imports must also migrate if used elsewhere.

## Migration order

1. Upgrade Play plugin and replace Akka imports/configuration while keeping Scala 2.13.
2. Run `sbt clean compile test` and the curl smoke tests.
3. Switch scalaVersion to a supported Scala 3 LTS patch and check dependency resolution (`sbt evicted`, `sbt dependencyTree`).
4. Repeat the smoke tests. Review third-party modules for Scala 3 and Pekko compatibility.

## Complete migrated source

### `build.sbt`

Enables PlayScala and Guice. Play supplies Pekko transitively.

```scala
name := "play-pekko-supervision"
version := "1.0.0"
scalaVersion := "3.3.7"
lazy val root = (project in file(".")).enablePlugins(PlayScala)
libraryDependencies += guice
```

### `project/plugins.sbt`

Loads the Play sbt plugin, which generates routes and manages the server.

```scala
addSbtPlugin("org.playframework" % "sbt-plugin" % "3.0.12")
```

### `project/build.properties`

Pins the sbt launcher version.

```text
sbt.version=1.10.7
```

### `app/actors/WorkerActor.scala`

The companion defines the protocol and Props factory. receive handles one message at a time; sender() is the Ask reply target. Integer division by zero deliberately throws. Lifecycle hooks demonstrate restart.

```scala
package actors
import org.apache.pekko.actor.{Actor, ActorLogging, Props}
object WorkerActor {
  def props: Props = Props[WorkerActor]()
  case class Calculate(a: Int, b: Int)
  case class Calculated(result: Int)
}
class WorkerActor extends Actor with ActorLogging {
  import WorkerActor._
  override def preStart(): Unit = log.info("Worker started")
  override def postStop(): Unit = log.info("Worker stopped")
  override def preRestart(reason: Throwable, message: Option[Any]): Unit = {
    log.warning(s"Restarting worker: ${reason.getMessage}")
    super.preRestart(reason, message)
  }
  override def receive: Receive = {
    case Calculate(a, b) =>
      // Deliberate failure for b == 0 demonstrates supervision.
      sender() ! Calculated(a / b)
  }
}
```

### `app/actors/SupervisorActor.scala`

context.actorOf establishes the parent-child relationship. OneForOneStrategy applies a directive only to the failed child. forward preserves the original sender. The restart budget is three within one minute.

```scala
package actors
import org.apache.pekko.actor._
import org.apache.pekko.actor.SupervisorStrategy._
import scala.concurrent.duration._
class SupervisorActor extends Actor with ActorLogging {
  import WorkerActor._
  private val worker = context.actorOf(WorkerActor.props, "worker")
  override val supervisorStrategy: SupervisorStrategy =
    OneForOneStrategy(maxNrOfRetries = 3, withinTimeRange = 1.minute) {
      case _: ArithmeticException => Restart
      case _: IllegalArgumentException => Resume
      case _: NullPointerException => Restart
      case _: Exception => Escalate
    }
  override def receive: Receive = {
    // Preserve the original Ask sender so the worker can reply directly.
    case message: Calculate => worker.forward(message)
  }
}
```

### `app/Module.scala`

bindActor creates a named ActorRef in the Play-managed system. The root Module is discovered automatically.

```scala
import actors.SupervisorActor
import com.google.inject.AbstractModule
import play.api.libs.concurrent.PekkoGuiceSupport
class Module extends AbstractModule with PekkoGuiceSupport {
  override def configure(): Unit = bindActor[SupervisorActor]("supervisor")
}
```

### `app/controllers/CalculatorController.scala`

Action.async returns Future[Result]. Ask creates a temporary reply endpoint; mapTo checks the reply type; map builds JSON; recover maps timeout to HTTP 504. No Await or blocking call is required.

```scala
package controllers
import javax.inject._
import actors.WorkerActor._
import org.apache.pekko.actor.ActorRef
import org.apache.pekko.pattern.{ask, AskTimeoutException}
import org.apache.pekko.util.Timeout
import play.api.mvc._
import play.api.libs.json.Json
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._
@Singleton
class CalculatorController @Inject()(cc: ControllerComponents,
    @Named("supervisor") supervisor: ActorRef)(implicit ec: ExecutionContext)
    extends AbstractController(cc) {
  implicit val timeout: Timeout = Timeout(3.seconds)
  def calculate(a: Int, b: Int): Action[AnyContent] = Action.async {
    (supervisor ? Calculate(a, b)).mapTo[Calculated]
      .map(response => Ok(Json.obj("result" -> response.result)))
      .recover { case _: AskTimeoutException =>
        GatewayTimeout(Json.obj("error" -> "Actor response timed out"))
      }
  }
}
```

### `conf/routes`

The router converts both path parameters to Int before invoking the controller.

```text
GET /calculate/:a/:b controllers.CalculatorController.calculate(a: Int, b: Int)
```

### `conf/application.conf`

Names the managed actor system and enables lifecycle logging.

```text
play.pekko.actor-system = "application"
pekko.loglevel = "INFO"
pekko.actor.debug.lifecycle = on
```

## Request lifecycle and testing

Use JDK 17 or 21 and sbt. Run `sbt clean compile` then `sbt run` from the project directory.

```bash
curl -i localhost:9000/calculate/10/2
curl -i localhost:9000/calculate/10/0
curl -i localhost:9000/calculate/20/4
```

Expected: 200 with result 5; 504 after three seconds; 200 with result 5. On division by zero, the worker throws ArithmeticException. Its parent orders Restart. The failed message is discarded; no reply arrives and Ask times out. The new instance retains the same ActorRef and remaining mailbox but ordinary instance state resets. The fourth failure within the restart window stops the worker; this example does not recreate a stopped worker. Restart the application to recover.

```mermaid
sequenceDiagram
 participant C as Controller
 participant S as Supervisor
 participant W as Worker
 C->>S: Ask Calculate(10,0)
 S->>W: forward
 W-->>S: ArithmeticException
 S-->>W: Restart
 Note over C: No reply; Ask times out
 C-->>C: HTTP 504
```

## Supervision directives

| Directive | Effect |
|---|---|
| Restart | New instance, same ActorRef, failed message discarded |
| Resume | Same instance and state, failed message discarded |
| Stop | Terminate child |
| Escalate | Delegate failure handling to parent supervision |

OneForOne affects only the failing child; AllForOne applies the directive to all siblings under the supervisor. `worker ! msg` normally sets the sender to the supervisor; `worker.forward(msg)` or `worker.tell(msg, sender())` preserves the Ask sender. Ask timeout does not cancel processing. A failed Future does not automatically trigger actor supervision; handle it explicitly, e.g. pipe a result back to self. Do not retry non-idempotent operations blindly.

## Better business error handling

Division by zero is normally a validation failure, not a system crash. Replace the response protocol with:

```scala
sealed trait Response
case class Calculated(result: Int) extends Response
case class CalculationFailed(reason: String) extends Response
```

Replace worker receive with:

```scala
override def receive: Receive = {
  case Calculate(_, 0) => sender() ! CalculationFailed("Division by zero")
  case Calculate(a, b) => sender() ! Calculated(a / b)
}
```

Change the controller pipeline to:

```scala
(supervisor ? Calculate(a, b)).mapTo[Response].map {
  case Calculated(result) => Ok(Json.obj("result" -> result))
  case CalculationFailed(reason) => BadRequest(Json.obj("error" -> reason))
}.recover {
  case _: AskTimeoutException => GatewayTimeout(Json.obj("error" -> "Request timed out"))
}
```

This returns 400 immediately for invalid input. Keep the original version for the crash demonstration. For a production actor, add explicit handling of stopped children, bounded workload, monitoring, and tests for failure and recovery. No database or durable state is provided.

## Verification

Source inspected, not compiled or executed here. Expected responses are not observed test results.

## References
- [Play 3.0 migration](https://www.playframework.com/documentation/3.0.x/Migration30)
- [Play Pekko integration](https://www.playframework.com/documentation/3.0.x/ScalaPekko)
- [Play Scala 3 support](https://www.playframework.com/documentation/3.0.x/Highlights29)
- [Pekko documentation](https://pekko.apache.org/docs/pekko/current/)
