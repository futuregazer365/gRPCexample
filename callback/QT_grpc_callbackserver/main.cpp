#include "QT_grpc_callbackserver.h"
#include <QtWidgets/QApplication>
int main(int argc, char *argv[])
{
    QApplication app(argc, argv);
    QT_grpc_callbackserver window;
    window.show();
    return app.exec();
}
