#include <QtCore/QCoreApplication>
#include "QT_grpc_callbackclient.h"
int main(int argc, char *argv[])
{
    QCoreApplication app(argc, argv);
    std::string target_str = "localhost:50051";
    auto channel =
        grpc::CreateChannel(target_str, grpc::InsecureChannelCredentials());
    ControllerClient client(channel);
    auto reader = client.GetSpinBox1Async();
    auto status = reader->Await();
    std::cout << "1 GetSpinBox1Async completed." << std::endl;
    return app.exec();
}
