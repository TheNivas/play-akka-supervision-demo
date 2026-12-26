package controllers

import javax.inject.*

import org.apache.pekko.actor.ActorRef
import org.apache.pekko.pattern.{ask, AskTimeoutException}
import org.apache.pekko.util.Timeout

import play.api.mvc.*
import play.api.libs.json.Json

import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

import actors.WorkerActor.Command.*
import actors.WorkerActor.Response
import actors.WorkerActor.Response.*

@Singleton
class CalculatorController @Inject()(
    cc: ControllerComponents,
    @Named("supervisor") supervisor: ActorRef
)(using ec: ExecutionContext)
    extends AbstractController(cc):

  given Timeout = Timeout(3.seconds)

  def calculate(a: Int, b: Int): Action[AnyContent] =
    Action.async {

      (supervisor ? Calculate(a, b))
        .mapTo[Response]
        .map {
          case Calculated(result) =>
            Ok(Json.obj("result" -> result))

          case CalculationFailed(reason) =>
            BadRequest(Json.obj("error" -> reason))
        }
        .recover {
          case _: AskTimeoutException =>
            GatewayTimeout(
              Json.obj("error" -> "Actor response timed out")
            )
        }
    }