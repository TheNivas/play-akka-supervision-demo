# Play 2.9 + Akka Classic supervision

A minimal HTTP calculator with no database or frontend. The source below is taken from the previously supplied ZIP.

## Architecture

```mermaid
flowchart TD
  Client --> Router --> Controller
  Controller -->|Ask| Supervisor
  Supervisor -->|forward| Worker
  Worker -->|reply| Controller
  Worker -. failure .-> Supervisor
  Supervisor -. restart .-> Worker
```

Actor hierarchy: `/user/supervisor/worker`. The supervisor must create its worker with `context.actorOf`, not `system.actorOf`.

## Complete implementation

### `build.sbt`

Enables PlayScala and Guice. Play supplies Akka transitively.

```scala
name := "play-akka-supervision"
version := "1.0.0"
scalaVersion := "2.13.16"
lazy val root = (project in file(".")).enablePlugins(PlayScala)
libraryDependencies += guice
```

### `project/plugins.sbt`

Loads the Play sbt plugin, which generates routes and manages the server.

```scala
addSbtPlugin("com.typesafe.play" % "sbt-plugin" % "2.9.7")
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
import akka.actor.{Actor, ActorLogging, Props}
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
import akka.actor._
import akka.actor.SupervisorStrategy._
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
import play.api.libs.concurrent.AkkaGuiceSupport
class Module extends AbstractModule with AkkaGuiceSupport {
  override def configure(): Unit = bindActor[SupervisorActor]("supervisor")
}
```

### `app/controllers/CalculatorController.scala`

Action.async returns Future[Result]. Ask creates a temporary reply endpoint; mapTo checks the reply type; map builds JSON; recover maps timeout to HTTP 504. No Await or blocking call is required.

```scala
package controllers
import javax.inject._
import actors.WorkerActor._
import akka.actor.ActorRef
import akka.pattern.{ask, AskTimeoutException}
import akka.util.Timeout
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
play.akka.actor-system = "application"
akka.loglevel = "INFO"
akka.actor.debug.lifecycle = on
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
- [Play Akka integration](https://www.playframework.com/documentation/2.9.x/ScalaAkka)
- [Akka fault tolerance](https://doc.akka.io/docs/akka/2.6/fault-tolerance.html)
