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
