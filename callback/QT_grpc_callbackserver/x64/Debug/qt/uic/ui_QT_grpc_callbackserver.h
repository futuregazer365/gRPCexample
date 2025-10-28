/********************************************************************************
** Form generated from reading UI file 'QT_grpc_callbackserver.ui'
**
** Created by: Qt User Interface Compiler version 6.9.2
**
** WARNING! All changes made in this file will be lost when recompiling UI file!
********************************************************************************/

#ifndef UI_QT_GRPC_CALLBACKSERVER_H
#define UI_QT_GRPC_CALLBACKSERVER_H

#include <QtCore/QVariant>
#include <QtGui/QAction>
#include <QtWidgets/QApplication>
#include <QtWidgets/QDoubleSpinBox>
#include <QtWidgets/QMainWindow>
#include <QtWidgets/QMenu>
#include <QtWidgets/QMenuBar>
#include <QtWidgets/QPushButton>
#include <QtWidgets/QSpinBox>
#include <QtWidgets/QStatusBar>
#include <QtWidgets/QTextEdit>
#include <QtWidgets/QToolBar>
#include <QtWidgets/QWidget>

QT_BEGIN_NAMESPACE

class Ui_QT_grpc_callbackserverClass
{
public:
    QAction *actionaction1;
    QWidget *centralWidget;
    QSpinBox *spinBox;
    QDoubleSpinBox *doubleSpinBox;
    QTextEdit *textEdit;
    QPushButton *pushButton;
    QMenuBar *menuBar;
    QMenu *menu;
    QToolBar *mainToolBar;
    QStatusBar *statusBar;

    void setupUi(QMainWindow *QT_grpc_callbackserverClass)
    {
        if (QT_grpc_callbackserverClass->objectName().isEmpty())
            QT_grpc_callbackserverClass->setObjectName("QT_grpc_callbackserverClass");
        QT_grpc_callbackserverClass->resize(600, 400);
        actionaction1 = new QAction(QT_grpc_callbackserverClass);
        actionaction1->setObjectName("actionaction1");
        centralWidget = new QWidget(QT_grpc_callbackserverClass);
        centralWidget->setObjectName("centralWidget");
        spinBox = new QSpinBox(centralWidget);
        spinBox->setObjectName("spinBox");
        spinBox->setGeometry(QRect(40, 30, 151, 41));
        doubleSpinBox = new QDoubleSpinBox(centralWidget);
        doubleSpinBox->setObjectName("doubleSpinBox");
        doubleSpinBox->setGeometry(QRect(40, 80, 151, 41));
        textEdit = new QTextEdit(centralWidget);
        textEdit->setObjectName("textEdit");
        textEdit->setGeometry(QRect(40, 130, 521, 201));
        pushButton = new QPushButton(centralWidget);
        pushButton->setObjectName("pushButton");
        pushButton->setGeometry(QRect(230, 40, 141, 31));
        QT_grpc_callbackserverClass->setCentralWidget(centralWidget);
        menuBar = new QMenuBar(QT_grpc_callbackserverClass);
        menuBar->setObjectName("menuBar");
        menuBar->setGeometry(QRect(0, 0, 600, 20));
        menu = new QMenu(menuBar);
        menu->setObjectName("menu");
        QT_grpc_callbackserverClass->setMenuBar(menuBar);
        mainToolBar = new QToolBar(QT_grpc_callbackserverClass);
        mainToolBar->setObjectName("mainToolBar");
        QT_grpc_callbackserverClass->addToolBar(Qt::ToolBarArea::TopToolBarArea, mainToolBar);
        statusBar = new QStatusBar(QT_grpc_callbackserverClass);
        statusBar->setObjectName("statusBar");
        QT_grpc_callbackserverClass->setStatusBar(statusBar);

        menuBar->addAction(menu->menuAction());
        menu->addAction(actionaction1);

        retranslateUi(QT_grpc_callbackserverClass);

        QMetaObject::connectSlotsByName(QT_grpc_callbackserverClass);
    } // setupUi

    void retranslateUi(QMainWindow *QT_grpc_callbackserverClass)
    {
        QT_grpc_callbackserverClass->setWindowTitle(QCoreApplication::translate("QT_grpc_callbackserverClass", "QT_grpc_callbackserver", nullptr));
        actionaction1->setText(QCoreApplication::translate("QT_grpc_callbackserverClass", "action1\\", nullptr));
        pushButton->setText(QCoreApplication::translate("QT_grpc_callbackserverClass", "\346\234\215\345\212\241\345\231\250\345\205\263\346\234\272", nullptr));
        menu->setTitle(QCoreApplication::translate("QT_grpc_callbackserverClass", "\350\217\234\345\215\225", nullptr));
    } // retranslateUi

};

namespace Ui {
    class QT_grpc_callbackserverClass: public Ui_QT_grpc_callbackserverClass {};
} // namespace Ui

QT_END_NAMESPACE

#endif // UI_QT_GRPC_CALLBACKSERVER_H
