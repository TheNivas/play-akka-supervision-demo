package actors

import org.apache.pekko.actor.*
import org.apache.pekko.actor.SupervisorStrategy.*

import scala.concurrent.duration.*

class SupervisorActor extends Actor with ActorLogging:

  import WorkerActor.Command

  private val worker = context.actorOf(WorkerActor.props, "worker")

  override val supervisorStrategy: SupervisorStrategy =
    OneForOneStrategy(
      maxNrOfRetries = 3,
      withinTimeRange = 1.minute
    ) {
      case _: ArithmeticException      => Restart
      case _: IllegalArgumentException => Resume
      case _: NullPointerException     => Restart
      case _: Exception                => Escalate
    }

  override def receive: Receive =
    case command: Command =>
      worker.forward(command)

